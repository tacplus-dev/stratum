// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.store;

import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.function.ToLongFunction;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.hazelcast.cluster.Member;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.HazelcastInstanceAware;
import com.hazelcast.map.IMap;
import com.hazelcast.topic.ITopic;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import com.github.tacplusdev.stratum.model.types.sys.errors.ProtoException;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoAppend;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoChange;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoKey;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoOp;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoReplayEntry;
import com.github.tacplusdev.stratum.model.types.sys.spec.Spec.Durability;
import com.github.tacplusdev.stratum.model.types.vservices.query.Query;

/**
 * A tenant's record store: its rows in memory, its writes made durable in the
 * tenant's journal before they are applied.
 *
 * <h2>Where state lives</h2>
 * Rows are in one Hazelcast map per record type (the generated query plane
 * scans them), each entry's revision in {@value #REVISIONS_MAP}, and the
 * store's place in the journal in {@value #META_MAP}. All of it is memory, and
 * every row stays resident: every read and query is served from it. None of it
 * is durable: the journal is ({@link RedoLog}; in production the
 * {@link ReplicatedJournal}, on every member's own volume, stratum#87). The
 * journal is for durability and recovery only: a start replays it into memory.
 * A soft deletion's stamp is kept with its row, in {@value #DELETED_AT_MAP}.
 *
 * <p>The Lucene disk tier ({@link LocalRecordIndex}: cold rows, disk-backed
 * scans and point reads, eviction) is the next generation and is dormant: the
 * store keeps it only over a {@link LocalRedoLog}, which no production path
 * builds. Every {@code localIndex != null} branch below belongs to it.
 *
 * <h2>The sequencer</h2>
 * The journal is one sequence per tenant, and an append is refused unless its
 * seq follows the last one exactly, so the store has exactly one writer of it:
 * the oldest member of the cluster, the sequencer. Every write and every point
 * read runs there; another member forwards it ({@link SequencerCall}). The
 * entry locks are therefore JVM locks in the sequencer. Every member journals
 * the sequencer's lines; a write is acked once enough of them hold it
 * ({@link ReplicatedJournal}).
 *
 * <h2>A write</h2>
 * <ol>
 *   <li>Take the entries' locks, in canonical order ({@link EntryLocks}).</li>
 *   <li>Check every op's condition against the stored entries: InsertIfAbsent
 *       on a present entry is ALREADY_EXISTS, ReplaceIfUnchanged or a conditional
 *       Delete on a changed one ABORTED, ReplaceIfUnchanged or Delete on an absent
 *       one NOT_FOUND. One
 *       failure refuses the whole operation and nothing is written.</li>
 *   <li>Assign the revisions and the next seq, and append the operation to the
 *       journal at the level it is owed: the highest of its types' levels and what
 *       it asked for. A MEMORY write is not appended. Revisions past the log's
 *       revision floor ({@link #REVISION_FLOOR_TYPE}) raise it in the same
 *       append, or, for a MEMORY write, in an append of the floor alone.</li>
 *   <li>Wait for the journal's ack at that level. No ack in time or a failed
 *       append refuses the write (UNAVAILABLE): nothing is applied and
 *       nothing is published, and the store replays before it writes again.</li>
 *   <li>Apply it to the maps, in seq order, publish it to the change feed, and
 *       answer.</li>
 * </ol>
 * Nothing reads or watches a write before its ack, because nothing is in the
 * maps or the feed before it.
 *
 * <h2>Start</h2>
 * Every start replays the tenant from the journal ({@link #catchUp}): the
 * snapshot, if the log has one, then the tail. Reads and writes are refused (UNAVAILABLE) until it has. A
 * member that becomes the sequencer replays too, applying only what the store
 * has not applied yet, so a write appended but never applied is not lost: the
 * log is the database. The next revision continues above the
 * highest one replayed, the revision floor included, so above every revision
 * ever handed out (stratum#82).
 */
public final class RecordStore {

    private static final Logger log = LoggerFactory.getLogger(RecordStore.class);

    /** Each entry's revision, keyed by {@link #revisionKey}. */
    public static final String REVISIONS_MAP = "stratum.revisions";
    /** Each soft-deleted entry's deletion stamp (D5), keyed by {@link #revisionKey}; none for a live row. */
    public static final String DELETED_AT_MAP = "stratum.deleted-at";
    /** The store's place in the journal and whether it has replayed. */
    public static final String META_MAP = "stratum.meta";
    /** Applied operations, published by the sequencer in commit order. */
    public static final String CHANGES_TOPIC = "stratum.changes";
    /** Writes and point reads forwarded to the sequencer. */
    public static final String SEQUENCER_EXECUTOR = "stratum.sequencer";

    static final String APPLIED_SEQ = "applied_seq";
    static final String LAST_REVISION = "last_revision";
    static final String WATCH_FLOOR = "watch_floor";
    static final String REPLAYED = "replayed";
    /**
     * The journal's clock floor as the sequencer last published it (D5): at least
     * every deadline a hiding answer was given for, published before that answer.
     * Every other member's time is floored at it ({@link #clock}), so no member
     * shows a row the sequencer has hidden, whatever its own clock says.
     */
    static final String CLOCK_FLOOR = "clock_floor";

    /**
     * The log's revision floor (stratum#82): one entry, never deleted, whose
     * revision is at least every revision the store has handed out. It is the
     * entry compaction always keeps, so a replay resumes above it whatever was
     * folded away or never logged (a MEMORY write). Not a record type: '/' is
     * in no proto name, so no build holds it and a replay only reads its
     * revision.
     */
    static final String REVISION_FLOOR_TYPE = "stratum/revision-floor";
    private static final RedoKey REVISION_FLOOR_KEY = RedoKey.newBuilder().setStringKey("floor").build();
    /** How far past a write's revisions the floor is raised, so few appends carry it. */
    static final long REVISION_FLOOR_STEP = 1024;

    /**
     * The journal's clock floor (stratum#89, decision D5): one entry, never
     * deleted, whose {@code deleted_at_ms} is at least every time the store has
     * decided anything by, carried in the field that holds the store's other
     * times (deletion stamps). Like {@link #REVISION_FLOOR_TYPE}, not a record
     * type: a replay only reads it, and the store's time after the replay starts
     * there, so a row hidden before a restart stays hidden after it whatever the
     * wall clock says. Only a journal carries it, since only a sequencer over one
     * stamps. A replay reads it from snapshot entries as well as the tail, and a
     * reign's baseline ({@link MemberJournal#fold}) keeps the entry's latest PUT
     * whole, {@code deleted_at_ms} included, so every reign starts the store's
     * time at least at every floor a write or a hiding decision was acked with.
     */
    static final String CLOCK_FLOOR_TYPE = "stratum/clock-floor";
    private static final RedoKey CLOCK_FLOOR_KEY = RedoKey.newBuilder().setStringKey("floor").build();
    /** How far one forward jump of the wall clock may move the store's time; see {@link #clock}. */
    public static final Duration DEFAULT_CLOCK_MAX_FORWARD = Duration.ofHours(1);
    /** How much faster than real time the store's time may run to catch up; see {@link #clock}. */
    public static final int DEFAULT_CLOCK_CATCH_UP_PERCENT = 5;

    private static final String USER_CONTEXT_KEY = "stratum.record-store";

    private final HazelcastInstance hz;
    private final RecordTypes types;
    private final RedoLog redo;
    /** The journal keeps no change history across a replay (see {@link #watchRevision}). */
    private final boolean localJournal;
    /** Next generation, dormant: null unless the journal was built with the disk tier. */
    private final LocalRecordIndex localIndex;
    private volatile long ackTimeoutMs;
    private final EntryLocks locks;
    private final Consumer<String> onSequencerWork;
    private final LongSupplier nowMs;
    /** A monotonic clock in milliseconds, which bounds how far the wall clock may move the store's time. */
    private final LongSupplier monoMs;
    private final long clockMaxForwardMs;
    private final int clockCatchUpPercent;
    private final ChangeFeed feed = new ChangeFeed(this::clock, this::holdExpiry);
    /** Appends the floors the feed waits for ({@link #holdExpiry}); never interrupted. Its thread starts on first use. */
    private final ExecutorService feedHolds = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "stratum-feed-hold");
        t.setDaemon(true);
        return t;
    });
    /**
     * Publishes the clock floor for the feed's holds ({@link #holdExpiry}), so the watch drain thread makes no
     * Hazelcast call; it never takes the gate.
     */
    private final ExecutorService floorPublisher = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "stratum-clock-floor");
        t.setDaemon(true);
        return t;
    });
    private final IMap<String, Long> revisions;
    private final IMap<String, Long> stamps;
    private final IMap<String, Long> meta;
    private final ITopic<ChangeFeed.Committed> changes;
    private final UUID changesListener;

    /** Writes hold it shared; a catch-up holds it exclusively. */
    private final ReentrantReadWriteLock gate = new ReentrantReadWriteLock();

    // The sequencer's place, meaningful only while inSync. Guarded by `order`.
    private final Object order = new Object();
    private long nextSeq;
    private long nextRevision;
    /** The revision floor appended to the log; no revision above it is handed out before it is acked. */
    private long revisionFloor;
    /** The clock floor appended to the journal, acked or not. */
    private long appendedClockFloor;
    /**
     * The clock floor the journal is known to hold: every append up to it is acked.
     * A journal acks an append only once W members have forced its line, so every
     * ack counted here is on W disks and in every later reign's baseline, including
     * a floor that rode on another write's append. It stays true on a member that
     * is no longer the sequencer.
     */
    private volatile long ackedClockFloor;
    /**
     * Whether a hiding answer this thread is giving, while it holds the gate, owes the clock floor: the
     * thread's outermost release publishes it ({@link #oweClockFloor}).
     */
    private final ThreadLocal<boolean[]> owedHere = ThreadLocal.withInitial(() -> new boolean[1]);
    private long nextTicket;
    private long turn;
    private volatile boolean inSync;
    private volatile boolean readable;

    public RecordStore(HazelcastInstance hz, RecordTypes types, RedoLog redo, Duration ackTimeout) {
        this(hz, types, redo, ackTimeout, DEFAULT_CLOCK_MAX_FORWARD, DEFAULT_CLOCK_CATCH_UP_PERCENT);
    }

    /**
     * {@code clockMaxForward} bounds how far one forward jump of the wall clock moves the store's time, and
     * {@code clockCatchUpPercent} how much faster than real time it may run after that (see {@link #clock}).
     */
    public RecordStore(HazelcastInstance hz, RecordTypes types, RedoLog redo, Duration ackTimeout,
                       Duration clockMaxForward, int clockCatchUpPercent) {
        this(hz, types, redo, ackTimeout, new EntryLocks(), traceId -> { }, System::currentTimeMillis,
                () -> System.nanoTime() / 1_000_000, clockMaxForward, clockCatchUpPercent);
    }

    RecordStore(HazelcastInstance hz, RecordTypes types, RedoLog redo, Duration ackTimeout, EntryLocks locks) {
        this(hz, types, redo, ackTimeout, locks, traceId -> { });
    }

    /** {@code onSequencerWork} is handed the trace_id of each read and write this member runs as the sequencer. */
    RecordStore(HazelcastInstance hz, RecordTypes types, RedoLog redo, Duration ackTimeout, EntryLocks locks,
                Consumer<String> onSequencerWork) {
        this(hz, types, redo, ackTimeout, locks, onSequencerWork, System::currentTimeMillis);
    }

    RecordStore(HazelcastInstance hz, RecordTypes types, RedoLog redo, Duration ackTimeout, EntryLocks locks,
                Consumer<String> onSequencerWork, LongSupplier nowMs) {
        this(hz, types, redo, ackTimeout, locks, onSequencerWork, nowMs, () -> System.nanoTime() / 1_000_000,
                DEFAULT_CLOCK_MAX_FORWARD, DEFAULT_CLOCK_CATCH_UP_PERCENT);
    }

    RecordStore(HazelcastInstance hz, RecordTypes types, RedoLog redo, Duration ackTimeout, EntryLocks locks,
                Consumer<String> onSequencerWork, LongSupplier nowMs, LongSupplier monoMs, Duration clockMaxForward,
                int clockCatchUpPercent) {
        if (clockMaxForward.toMillis() <= 0) {
            throw new IllegalArgumentException("the clock's forward bound must be positive");
        }
        if (clockCatchUpPercent < 1 || clockCatchUpPercent > 100) {
            throw new IllegalArgumentException("the clock's catch-up rate must be 1 to 100 percent");
        }
        this.nowMs = nowMs;
        this.monoMs = monoMs;
        this.clockMaxForwardMs = clockMaxForward.toMillis();
        this.clockCatchUpPercent = clockCatchUpPercent;
        this.hz = hz;
        this.types = types;
        this.redo = redo;
        this.localJournal = redo instanceof LocalRedoLog || redo instanceof ReplicatedJournal;
        this.localIndex = redo instanceof LocalRedoLog local ? local.newIndex(types) : null;
        this.ackTimeoutMs = ackTimeout.toMillis();
        this.locks = locks;
        this.onSequencerWork = onSequencerWork;
        this.revisions = hz.getMap(REVISIONS_MAP);
        this.stamps = hz.getMap(DELETED_AT_MAP);
        this.meta = hz.getMap(META_MAP);
        this.changes = hz.getReliableTopic(CHANGES_TOPIC);
        this.changesListener = changes.addMessageListener(new ChangeListener(feed));
        hz.getUserContext().put(USER_CONTEXT_KEY, this);
        hz.getCluster().addMembershipListener(new com.hazelcast.cluster.MembershipListener() {
            @Override
            public void memberAdded(com.hazelcast.cluster.MembershipEvent e) {
                // A cluster merge can make another member the oldest. This one then
                // stops writing the log, and must replay if it is ever its writer again.
                if (!isSequencer()) {
                    inSync = false;
                }
            }

            @Override
            public void memberRemoved(com.hazelcast.cluster.MembershipEvent e) {
                // The sequencer may have left. If this member is the new one it
                // does not know the log's tail: it replays before it writes.
                if (isSequencer() && inSync && !e.getMember().localMember()) {
                    log.info("member {} left; this member is the sequencer and replays before its next write",
                            e.getMember().getAddress());
                    inSync = false;
                }
            }
        });
    }

    public HazelcastInstance hazelcast() { return hz; }

    /** How long a write waits for the journal's ack before it is refused. */
    public void setAckTimeout(Duration ackTimeout) {
        this.ackTimeoutMs = ackTimeout.toMillis();
    }

    public RecordTypes types() { return types; }

    public ChangeFeed feed() { return feed; }

    /**
     * The generated watch's per-delivery check for {@code type} ({@link ChangeFeed#deliverable}, asked right before
     * each delivery, tacplus#1303), or null for a type with no deletion grace, which needs none: no change of it
     * ever carries a deadline. {@code revisionOf} reads a buffered change's revision. A type this store does not
     * hold is refused, never left unchecked.
     */
    public <C> Predicate<C> deliverable(String type, ToLongFunction<C> revisionOf) {
        RecordType t = types.byName(type);
        if (t == null) {
            throw new IllegalArgumentException("this store holds no record type " + type);
        }
        if (!t.hasDeletionGrace()) {
            return null;
        }
        return c -> feed.deliverable(type, revisionOf.applyAsLong(c));
    }

    /**
     * The generated watch's per-delivery check for a snapshot item of {@code type} (tacplus#1321, asked right before
     * each item is sent), for a snapshot whose watch resumes after {@code revision}; or null for a type with no
     * deletion grace, none of whose rows expires.
     *
     * <p>While the row still holds the item's bytes, its stamp decides: the item is rejected once the store's time
     * has reached the row's deadline (the stamp plus the grace). Once the row has changed since the snapshot read
     * it, the item is rejected when the row is gone (a purge, whose change may not have reached this member's feed
     * yet: the stamp goes with the row), when this member's feed does not hold the row's latest change yet, or when
     * a change of the row after the snapshot has expired ({@link ChangeFeed#itemDeliverable}) or the row's current
     * stamp has. A clock that cannot tell rejects any item whose row can expire. A fresh snapshot reads the rows'
     * current bytes, so none of this rejects it for good.
     *
     * <p>Every delete removes the row, then its revision, then its stamp, and every write sets the row and its
     * revision before its stamp, so the stamp is read first. It reads the row's stamp and row (and, once it has
     * changed, its revision) from the maps for every item, and does not wait for the journal's floor: rejecting
     * reveals nothing. A type this store does not hold is refused, never left unchecked.
     */
    public <T extends Message> Predicate<T> itemDeliverable(String type, long revision) {
        RecordType t = types.byName(type);
        if (t == null) {
            throw new IllegalArgumentException("this store holds no record type " + type);
        }
        if (!t.hasDeletionGrace()) {
            return null;
        }
        return item -> {
            EntryId id = new EntryId(type, t.keyOf(item));
            String key = revisionKey(id);
            Long stamp = stamps.get(key);
            Message current = map(t).get(id.mapKey());
            if (!item.equals(current)) {
                if (current == null) {
                    return false;
                }
                Long latest = revisions.get(key);
                if (latest == null || latest > feed.lastRevision(type)
                        || !feed.itemDeliverable(type, id.mapKey(), revision)) {
                    return false;
                }
            }
            long deadline = stamp == null ? 0 : t.stampDeadline(stamp);
            if (deadline == 0) {
                return true;
            }
            try {
                return clock() < deadline;
            } catch (RuntimeException invalidClock) {
                return false;
            }
        };
    }

    /** Whether this member is the one that writes the journal. */
    public boolean isSequencer() {
        Set<Member> members = hz.getCluster().getMembers();
        return !members.isEmpty() && members.iterator().next().localMember();
    }

    /**
     * Whether reads are served: after the first replay, and on the production
     * journals only while no reign is pending or under way ({@link #readReign}).
     * Otherwise reads of the resident maps go on while the store is out of sync;
     * the dormant disk tier also requires a completely rebuilt, synchronized index.
     */
    public boolean readable() {
        return readReign() != 0;
    }

    /**
     * The reign reads are served under, 0 while they are not ({@link #readable}); 1 over a log that does not
     * rebuild the maps at a reign. On the production journals, the completed reign while this member knows of no
     * reign pending or under way, so the maps hold every applied row. A reign rebuilds the maps from the best
     * journal, and until its replay has completed they can be missing rows: after a loss of partitions (more
     * members lost at once than a map has copies) the maps lose rows, while stratum.meta can keep the last
     * applied revision and the replayed mark. A watch would then answer a snapshot missing rows at a positive
     * revision, which tells a receiver to drop them (tacplus#1285), and a Get NOT_FOUND. Every member serves only
     * while its journal holds the baseline of a reign the sequencer completed and the cluster's members are still
     * that reign's ({@link ReplicatedJournal#readReign}): one that restarted or joined does not until a reign
     * re-bases it, none does once the member list changes, and none from a reign's promise until the store holds
     * its baseline. The sequencer also serves only while in sync: once its reign's replay has completed, and until
     * a failed write. A read checks it again after it reads ({@link #requireStillReadable}).
     */
    private long readReign() {
        if (!((localIndex == null || inSync) && hasReplayed())) {
            return 0;
        }
        if (!(redo instanceof ReplicatedJournal journal)) {
            return 1;
        }
        return !isSequencer() || inSync() ? journal.readReign() : 0;
    }

    /** Whether this member or a prior sequencer has finished the first replay. */
    private boolean hasReplayed() {
        if (!readable) {
            Long r = meta.get(REPLAYED);
            readable = r != null && r == 1L;
        }
        return readable;
    }

    /** UNAVAILABLE until {@link #readable}; answers the reign a read starts under, for {@link #requireStillReadable}. */
    public long requireReadable() throws ProtoException {
        long reign = readReign();
        if (reign == 0) {
            throw new ProtoException(ProtoException.UNAVAILABLE,
                    "the record store has not replayed its tenant from the journal yet, or a reign that rebuilds it"
                            + " has not completed; retry");
        }
        return reign;
    }

    /**
     * After a read: UNAVAILABLE unless reads are still served under {@code reign}, which {@link #requireReadable}
     * answered before it. A loss of partitions during the read may have left rows out of it, and a reign that then
     * rebuilt the maps and completed before the read ended reopens reads under another reign (stratum#110 review).
     */
    public void requireStillReadable(long reign) throws ProtoException {
        if (readReign() != reign) {
            throw new ProtoException(ProtoException.UNAVAILABLE,
                    "the cluster's members changed, or a reign rebuilt the record store, during this read; retry");
        }
    }

    /**
     * One scan for a generated record predicate. Only matching rows reach the
     * collector. Durable rows are never copied into Hazelcast by a scan.
     */
    public <T extends Message> long scan(String name, Class<T> rowClass,
            Predicate<T> matches, Consumer<T> collect) throws ProtoException {
        return scan(name, rowClass, matches, collect, null);
    }

    /**
     * Local replay restores rows and the durable revision floor, but not a
     * contiguous change history. A cursor below that floor could miss deletes.
     * Keep the check and snapshot in the same replay generation. A cursor from
     * before a change of {@code type} whose row has since expired relists too:
     * the feed no longer hands that change on (D5), and the watcher would keep
     * the row as it last saw it. The snapshot's revision is at least the last
     * revision applied before it, so on every member an empty snapshot is
     * complete at a positive revision once anything was written.
     */
    public long watchRevision(String type, long fromRevision, LongSupplier snapshot) {
        if (!localJournal) {
            return snapshot.getAsLong();
        }
        gate.readLock().lock();
        try {
            long reign = requireReadable();
            // Only the sequencer replays. A peer has no local recovery marker, and a nonzero
            // resume skips the snapshot even if the peer's change history is empty.
            Long floor = meta.get(WATCH_FLOOR);
            if (floor == null) {
                throw new ProtoException(ProtoException.UNAVAILABLE, "watch replay is not complete; retry");
            }
            if (fromRevision > 0 && fromRevision < floor) {
                throw new ProtoException(ProtoException.OUT_OF_RANGE,
                        "watch predates local replay; request a fresh snapshot from revision zero");
            }
            if (fromRevision > 0 && feed.resumeMustRelist(type, fromRevision)) {
                throw new ProtoException(ProtoException.OUT_OF_RANGE,
                        "this watch would resume across a soft deletion, which can expire before it is handed on;"
                                + " request a fresh snapshot from revision zero");
            }
            // Every change at or below the last applied revision, read before the scan, is in the maps the scan
            // reads, deletions included, on every member: each write applies its rows before it sets it, and a
            // replay sets it once its rows are in. A member that did not run the replay (every other member after
            // a full restart, or one that joined later) has delivered none of the rows' changes and holds no
            // replay floor of its own, so without this an empty snapshot there is at 0, which tells a receiver to
            // keep the rows it holds (tacplus#1277). Resident types only, as in scanSnapshot: the dormant disk
            // tier's index is this member's own. Like the feed's cursor, it relies on the maps holding every
            // applied row, which a loss of partitions breaks until the next reign's replay: requireReadable
            // refuses until then (readReign).
            RecordType t = types.byName(type);
            boolean resident = t != null && (localIndex == null || t.durability() == Durability.DURABILITY_MEMORY);
            long applied = resident ? meta.getOrDefault(LAST_REVISION, 0L) : 0;
            long revision = Math.max(Math.max(floor, applied), snapshot.getAsLong());
            // A loss of partitions during the scan may have left rows out of it: refused, as one before it is,
            // also once a reign has rebuilt the maps since.
            requireStillReadable(reign);
            if (fromRevision > revision) {
                throw new ProtoException(ProtoException.OUT_OF_RANGE,
                        "watch cursor is ahead of the store; request a fresh snapshot from revision zero");
            }
            return revision;
        } finally {
            releaseShared();
        }
    }

    /**
     * Capture a namespace-free Watch snapshot with its revision: from the same pinned reader on the disk tier;
     * over the resident maps, from the rows' revisions, capped at the last revision applied before the scan.
     * Only the tests call it: every record the plane serves has a namespace.
     */
    public <T extends Message> long scanSnapshot(String name, Class<T> rowClass, List<T> snapshot) {
        AtomicLong cursor = new AtomicLong(feed.lastRevision(name));
        RecordType type = types.byName(name);
        boolean resident = type != null
                && (localIndex == null || type.durability() == Durability.DURABILITY_MEMORY);
        // Writes apply in revision order, each sets its rows before the last revision, and a replay sets it once
        // its rows are in: every change at or below the last revision read here is in the maps the scan reads.
        long applied = resident ? meta.getOrDefault(LAST_REVISION, 0L) : 0;
        scan(name, rowClass, row -> true, snapshot::add, cursor);
        if (resident) {
            // Map-backed records raise the cursor to their rows' revisions, which this member's feed may not have
            // delivered (a replay, a member that joined later), read after the scan. Capped at the last revision
            // applied before it: a row's revision past that may be a change that landed after the scan read the
            // row, which the watch would then skip (stratum#89). The feed hands such a change on.
            long rows = 0;
            for (T row : snapshot) {
                rows = Math.max(rows, revision(name, type.keyOf(row)));
            }
            cursor.accumulateAndGet(Math.min(applied, rows), Math::max);
        }
        return cursor.get();
    }

    private <T extends Message> long scan(String name, Class<T> rowClass, Predicate<T> matches,
            Consumer<T> collect, AtomicLong cursor) {
        RecordType type = types.byName(name);
        if (type == null) {
            throw new ProtoException(ProtoException.INVALID_ARGUMENT, "unknown record type " + name);
        }
        Predicate<Message> admit = message -> {
            if (Thread.currentThread().isInterrupted() || io.grpc.Context.current().isCancelled()) {
                throw new ProtoException(ProtoException.CANCELLED, "record scan cancelled");
            }
            return matches.test(rowClass.cast(message));
        };
        if (localIndex != null) {
            gate.readLock().lock();
        }
        try {
            long reign = requireReadable();
            if (localIndex != null && type.durability() != Durability.DURABILITY_MEMORY) {
                try {
                    // One page is one pinned reader at one store time (D5): a row whose
                    // soft deletion is past its deadline then is not in it. A later page
                    // pins a new reader at a later time, so a row that expires between
                    // pages is left out of the later ones; nothing already returned is
                    // taken back.
                    long now = type.hasDeletionGrace() ? clock() : 0;
                    Map<String, Long> hidden = new HashMap<>();
                    long[] latest = new long[1];
                    long n = localIndex.scan(type, current -> {
                        if (!admit.test(current.row)) {
                            return false;
                        }
                        long deadline = type.deletionDeadline(current.row, current.deletedAtMs);
                        if (deadline > 0 && now >= deadline) {
                            hidden.put(EntryId.mapKey(type.keyOf(current.row)), current.revision);
                            latest[0] = Math.max(latest[0], deadline);
                            return false;
                        }
                        collect.accept(rowClass.cast(current.row));
                        if (cursor != null) {
                            cursor.accumulateAndGet(current.revision, Math::max);
                        }
                        return true;
                    });
                    if (!hidden.isEmpty()) {
                        // trace: unrelated: a scan carries no request's trace_id to the store
                        holdTime(latest[0], "");
                        // Every write that took its ticket before the floor was acked is applied
                        // now, and every later one reads a time at or past the deadline. One
                        // decided before the deadline (an undelete) may have changed a row this
                        // page hid; answering the page would hide a row that is back. The
                        // collector has seen the page's rows; they go with the refusal.
                        for (Map.Entry<String, Long> h : hidden.entrySet()) {
                            Stored row = localIndex.get(type, h.getKey());
                            if (row != null && row.revision != h.getValue()) {
                                throw new ProtoException(ProtoException.UNAVAILABLE,
                                        "a row changed while this scan hid it as expired; retry");
                            }
                        }
                    }
                    requireStillReadable(reign);
                    return n;
                } catch (java.io.UncheckedIOException failure) {
                    inSync = false;
                    throw new ProtoException(ProtoException.UNAVAILABLE, "local index scan failed", failure);
                }
            }
            long n = localJournal && type.hasDeletionGrace()
                    ? scanHidingExpired(type, rowClass, admit, collect)
                    : map(type).values().stream().filter(message -> {
                        if (!admit.test(message)) {
                            return false;
                        }
                        collect.accept(rowClass.cast(message));
                        return true;
                    }).count();
            // A loss of partitions during the scan may have left rows out of it (stratum#110 review).
            requireStillReadable(reign);
            return n;
        } catch (ProtoException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw new ProtoException(ProtoException.INTERNAL, "record scan failed", failure);
        } finally {
            if (localIndex != null) {
                releaseShared();
            }
        }
    }

    /**
     * A scan of a type with a deletion grace over the resident maps, which leaves
     * out every row whose soft deletion is past its deadline (D5). A row this
     * member's time finds past its deadline is held back; the latest such
     * deadline goes to {@link #holdUpTo}, and only the rows whose deadline the
     * answer covers are left out: the sequencer's time has reached them and the
     * journal's floor keeps them hidden. The others are handed on after all. As
     * on the disk tier, a row that changed meanwhile (an undelete decided before
     * the deadline) refuses the scan, since the answer would hide a row that is back.
     */
    private <T extends Message> long scanHidingExpired(RecordType type, Class<T> rowClass, Predicate<Message> admit,
            Consumer<T> collect) {
        record Held(Message row, String revisionKey, long deadline, long revision) { }
        long now = 0;
        long latest = 0;
        long n = 0;
        List<Held> held = new ArrayList<>();
        for (Map.Entry<String, Message> e : map(type).entrySet()) {
            Message row = e.getValue();
            if (!admit.test(row)) {
                continue;
            }
            if (type.isDeleted(row)) {
                String revisionKey = type.fullName() + '\u0000' + e.getKey();
                Long stamp = stamps.get(revisionKey);
                long deadline = type.deletionDeadline(row, stamp == null ? 0 : stamp);
                if (deadline > 0) {
                    if (now == 0) {
                        now = clock();
                    }
                    if (now >= deadline) {
                        Long revision = revisions.get(revisionKey);
                        held.add(new Held(row, revisionKey, deadline, revision == null ? 0 : revision));
                        latest = Math.max(latest, deadline);
                        continue;
                    }
                }
            }
            collect.accept(rowClass.cast(row));
            n++;
        }
        if (held.isEmpty()) {
            return n;
        }
        // trace: unrelated: a scan carries no request's trace_id to the store
        long covered = holdUpTo(latest, "");
        // Every write that took its ticket before the floor was acked is applied now, and every later one
        // reads a time at or past the deadlines covered.
        for (Held h : held) {
            if (h.deadline() > covered) {
                collect.accept(rowClass.cast(h.row()));
                n++;
                continue;
            }
            Long revision = revisions.get(h.revisionKey());
            if (revision != null && revision != h.revision()) {
                throw new ProtoException(ProtoException.UNAVAILABLE,
                        "a row changed while this scan hid it as expired; retry");
            }
        }
        return n;
    }

    /** Rows held across every record type. */
    public long rowCount() {
        if (localIndex != null) {
            gate.writeLock().lock();
        }
        try {
            if (localIndex != null) {
                requireReadable();
            }
            long n = 0;
            for (RecordType t : types.all()) {
                n += localIndex == null || t.durability() == Durability.DURABILITY_MEMORY
                        ? map(t).size() : localIndex.size(t);
            }
            return n;
        } finally {
            if (localIndex != null) {
                gate.writeLock().unlock();
            }
        }
    }

    private IMap<String, Message> map(RecordType t) {
        return hz.getMap(t.fullName());
    }

    static String revisionKey(EntryId id) {
        return id.type() + '\u0000' + id.mapKey();
    }

    /**
     * The revision of the entry of {@code type} with {@code key}, 0 when the
     * store holds none, read on this member. Unlike {@link ChangeFeed#lastRevision},
     * which counts only what this member's feed has delivered, it holds for an
     * entry replayed from the journal or written before this member joined.
     */
    public long revision(String type, RedoKey key) {
        EntryId id = new EntryId(type, key);
        if (localIndex != null) {
            RecordType t = types.byName(type);
            if (t == null) {
                return 0L;
            }
            if (t.durability() != Durability.DURABILITY_MEMORY) {
                gate.readLock().lock();
                try (EntryLocks.Hold held = locks.lockEntries(List.of(id))) {
                    Stored current = indexedRow(t, id.mapKey());
                    return current == null ? 0L : current.revision;
                } finally {
                    gate.readLock().unlock();
                }
            }
        }
        Long r = revisions.get(revisionKey(id));
        return r == null ? 0L : r;
    }

    // -----------------------------------------------------------------------
    // Start: replay
    // -----------------------------------------------------------------------

    /**
     * Brings the sequencer's place in the log up to date: replays the tenant and
     * applies whatever the store has not applied. Does nothing on a member that
     * is not the sequencer, or on one already in sync.
     *
     * @throws ProtoException UNAVAILABLE when the journal cannot be replayed
     */
    public void catchUp() throws ProtoException {
        // trace: unrelated: a start's or the keeper's replay, which no request causes
        catchUp("");
    }

    /** {@link #catchUp()} for the write whose {@code traceId} found the store out of sync. */
    private void catchUp(String traceId) throws ProtoException {
        if (!isSequencer() || inSync()) {
            return;
        }
        gate.writeLock().lock();
        try {
            if (!isSequencer() || inSync()) {
                return;
            }
            replayLocked(traceId);
        } finally {
            releaseExclusive();
        }
    }

    private void replayLocked(String traceId) throws ProtoException {
        long applied = meta.getOrDefault(APPLIED_SEQ, 0L);
        long lastRevision = meta.getOrDefault(LAST_REVISION, 0L);
        boolean fresh = applied == 0 && !hasReplayed();
        // A log that rebuilds replaces every logged row from itself, whatever was applied.
        boolean rebuild = redo.rebuildsOnReplay();
        inSync = false;
        redo.reset();
        // Peers can become readable before replay() returns. Withhold the old floor until the new
        // one is published so no watch can resume across a replay that has cleared the history.
        Long previous = localJournal ? meta.remove(WATCH_FLOOR) : null;
        Replay r = new Replay(rebuild ? 0 : applied, fresh, rebuild);
        long started = System.currentTimeMillis();
        try {
            if (localIndex == null) {
                redo.replay(traceId, r::entry);
            } else {
                // Rebuild from every operation, including those already applied to
                // Hazelcast. Do not deliver cache or Watch changes if indexing fails.
                localIndex.close();
                List<RedoReplayEntry> recovered = new ArrayList<>();
                redo.replay(traceId, recovered::add);
                for (RedoReplayEntry entry : recovered) {
                    localIndex.stage(entry.getChangesList());
                }
                localIndex.publish();
                recovered.forEach(r::entry);
            }
            r.end();
        } catch (RuntimeException e) {
            throw new ProtoException(ProtoException.UNAVAILABLE,
                    "replaying the tenant from the journal failed: " + e.getMessage(), e);
        }
        synchronized (order) {
            nextSeq = r.lastSeq + 1;
            // r.maxRevision counts the revision floor's entry, which every revision
            // handed out before is at most, however much was compacted or not logged.
            nextRevision = Math.max(r.maxRevision, lastRevision) + 1;
            revisionFloor = nextRevision - 1;
            // Warm replay may retain unlogged rows. Only a cold start,
            // which loses those rows, takes the marker above the reserved
            // range. Preserve that marker on retries. A lost floor (e.g. the previous sequencer died
            // during replay) may also have issued it, so the next write must skip it too.
            if (localJournal && revisionFloor > 0 && (fresh || previous == null || previous > revisionFloor)) {
                nextRevision++;
            }
            nextTicket = 0;
            turn = 0;
            // The journal's clock floor, which the store's time starts at (D5).
            appendedClockFloor = r.clockFloor;
            ackedClockFloor = r.clockFloor;
        }
        startClock(r.clockFloor);
        // Published again before the store serves: stratum.meta may have lost it. A failure fails the replay,
        // like the stratum.meta writes below.
        if (r.clockFloor > 0) {
            raiseMetaFloor(r.clockFloor);
        }
        meta.set(APPLIED_SEQ, r.lastSeq);
        // Keep the derived snapshot marker out of the durable high-water
        // calculation. Replaying the same journal must yield the same marker.
        meta.set(LAST_REVISION, revisionFloor);
        if (localJournal) {
            meta.set(WATCH_FLOOR, nextRevision - 1);
        }
        meta.set(REPLAYED, 1L);
        readable = true;
        inSync = true;
        log.info("replayed the tenant from the journal in {} ms: log at seq {}, {} operation(s) applied"
                        + " (store had applied seq {}), next revision {}",
                System.currentTimeMillis() - started, r.lastSeq, r.appliedOps, applied, nextRevision);
    }

    /** One replay's progress. */
    private final class Replay {
        final long applied;
        final boolean fresh;
        final boolean rebuild;
        long lastSeq;
        long maxRevision;
        long clockFloor;
        long appliedOps;
        boolean inSnapshot = true;
        boolean resync;
        final Map<String, Set<String>> snapshotKeys = new HashMap<>();

        Replay(long applied, boolean fresh, boolean rebuild) {
            this.applied = applied;
            this.fresh = fresh;
            this.rebuild = rebuild;
            // A rebuilding log reconciles the maps at every replay, even on a member that has not replayed
            // before and finds the store's place gone: rows may survive in partitions the place did not.
            this.resync = rebuild;
            this.lastSeq = applied;
        }

        void entry(RedoReplayEntry e) {
            if (e.getFromSnapshot()) {
                if (e.getSeq() <= applied) {
                    // The maps already hold everything this snapshot folds in.
                    noteRevisions(e);
                    return;
                }
                resync = true;
                apply(e, false);
                for (RedoChange c : e.getChangesList()) {
                    snapshotKeys.computeIfAbsent(c.getRecordType(), t -> new HashSet<>())
                            .add(EntryId.mapKey(c.getKey()));
                }
            } else {
                endSnapshot();
                if (e.getSeq() <= applied) {
                    noteRevisions(e);
                    return;
                }
                apply(e, !fresh && !resync);
            }
            lastSeq = Math.max(lastSeq, e.getSeq());
        }

        void end() {
            endSnapshot();
            if (resync && (rebuild || !fresh)) {
                // The rows were rebuilt underneath any open watch: end them all, on
                // every member, so each re-watches from a snapshot.
                changes.publish(new ChangeFeed.Committed(List.of(), true));
            }
        }

        /**
         * A snapshot newer than what the maps hold replaces them: an entry the
         * snapshot does not carry was deleted inside it.
         */
        private void endSnapshot() {
            if (!inSnapshot) {
                return;
            }
            inSnapshot = false;
            if (!resync || (fresh && !rebuild)) {
                return;
            }
            // A whole-type operation: the map locks, the rare case they exist for.
            List<String> logged = new ArrayList<>();
            for (RecordType t : types.all()) {
                // A MEMORY type's rows are never in the log, so the snapshot's
                // silence about them is not a delete.
                if (t.durability() != Durability.DURABILITY_MEMORY) {
                    logged.add(t.fullName());
                }
            }
            try (EntryLocks.Hold held = locks.lockMaps(logged)) {
                for (String name : logged) {
                    RecordType t = types.byName(name);
                    Set<String> keep = snapshotKeys.getOrDefault(name, Set.of());
                    for (String k : new ArrayList<>(map(t).keySet())) {
                        if (!keep.contains(k)) {
                            map(t).delete(k);
                            revisions.delete(name + '\u0000' + k);
                            stamps.delete(name + '\u0000' + k);
                        }
                    }
                }
            }
        }

        private void noteRevisions(RedoReplayEntry e) {
            for (RedoChange c : e.getChangesList()) {
                note(c);
            }
        }

        private void note(RedoChange c) {
            maxRevision = Math.max(maxRevision, c.getRevision());
            if (CLOCK_FLOOR_TYPE.equals(c.getRecordType())) {
                clockFloor = Math.max(clockFloor, c.getDeletedAtMs());
            }
        }

        private void apply(RedoReplayEntry e, boolean publish) {
            boolean reset = false;
            List<ChangeFeed.Change> out = new ArrayList<>();
            for (RedoChange c : e.getChangesList()) {
                note(c);
                RecordType t = types.byName(c.getRecordType());
                if (t == null) {
                    // A type this build no longer holds: its rows stay in the log.
                    continue;
                }
                EntryId id = new EntryId(t.fullName(), c.getKey());
                if (c.getOp() == RedoOp.REDO_OP_DELETE) {
                    Message old = map(t).remove(id.mapKey());
                    revisions.delete(revisionKey(id));
                    stamps.delete(revisionKey(id));
                    if (old != null && t.hasDeletionGrace() && t.isDeleted(old)) {
                        // A replay does not know whether a soft deletion it removes had
                        // expired: reset rather than hand its bytes on (D5).
                        reset = true;
                    } else if (old != null) {
                        out.add(new ChangeFeed.Change(t.fullName(), id.mapKey(), ChangeFeed.Kind.DELETE,
                                t.namespaceOf(old), old.toByteArray(), c.getRevision()));
                    } else if (localIndex != null) {
                        // An evicted row's delete has neither namespace nor previous
                        // bytes. Reset the watch instead of publishing a partial batch.
                        reset = true;
                    }
                } else {
                    Message row;
                    try {
                        row = t.parse(c.getValue());
                    } catch (InvalidProtocolBufferException ex) {
                        throw new IllegalStateException("journal entry seq " + e.getSeq() + " holds a "
                                + t.fullName() + " that does not parse", ex);
                    }
                    Message old = map(t).put(id.mapKey(), row);
                    revisions.set(revisionKey(id), c.getRevision());
                    keepStamp(revisionKey(id), c.getDeletedAtMs());
                    out.add(new ChangeFeed.Change(t.fullName(), id.mapKey(),
                            old == null ? ChangeFeed.Kind.ADD : ChangeFeed.Kind.MODIFY,
                            t.namespaceOf(row), c.getValue().toByteArray(), c.getRevision(),
                            t.deletionDeadline(row, c.getDeletedAtMs())));
                }
            }
            appliedOps++;
            if (publish && (reset || !out.isEmpty())) {
                changes.publish(new ChangeFeed.Committed(reset ? List.of() : out, reset));
            }
        }
    }

    // -----------------------------------------------------------------------
    // Writes
    // -----------------------------------------------------------------------

    /**
     * Applies an operation (one write, or an Apply of several), all or nothing,
     * once the journal has acked it. Runs on the sequencer; any other member
     * forwards it.
     */
    public Query.RecordApplyResponse apply(Query.RecordApplyRequest request) throws ProtoException {
        if (!isSequencer()) {
            byte[] reply = forward(SequencerCall.apply(request));
            try {
                return Query.RecordApplyResponse.parseFrom(reply);
            } catch (InvalidProtocolBufferException e) {
                throw new ProtoException(ProtoException.INTERNAL, "sequencer reply: " + e.getMessage(), e);
            }
        }
        return applyHere(request);
    }

    Query.RecordApplyResponse applyHere(Query.RecordApplyRequest request) throws ProtoException {
        List<WriteOp> ops = new ArrayList<>();
        for (Query.RecordOp op : request.getOpsList()) {
            ops.add(types.decode(op));
        }
        return applyHere(ops, Durability.forNumber(request.getDurabilityValue()), request.getTraceId());
    }

    /** A single write under its caller's trace_id. Only the tests call it: the plane writes through {@link #apply}. */
    Query.RecordWriteResult write(WriteOp op, String traceId) throws ProtoException {
        if (isSequencer()) {
            return writeHere(op, traceId);
        }
        byte[] reply = forward(SequencerCall.write(op, traceId));
        try {
            return Query.RecordWriteResult.parseFrom(reply);
        } catch (InvalidProtocolBufferException e) {
            throw new ProtoException(ProtoException.INTERNAL, "sequencer reply: " + e.getMessage(), e);
        }
    }

    private Query.RecordWriteResult writeHere(WriteOp op, String traceId) throws ProtoException {
        return applyHere(List.of(op), op.durability, traceId).getResults(0);
    }

    private Query.RecordApplyResponse applyHere(List<WriteOp> ops, Durability requested, String traceId) throws ProtoException {
        onSequencerWork.accept(traceId);
        if (ops.isEmpty()) {
            throw new ProtoException(ProtoException.INVALID_ARGUMENT, "the operation carries no write");
        }
        Set<EntryId> seen = new HashSet<>();
        List<EntryId> entries = new ArrayList<>();
        Durability owed = higher(Durability.DURABILITY_MEMORY, requested);
        for (WriteOp op : ops) {
            if (!seen.add(op.entry)) {
                throw new ProtoException(ProtoException.INVALID_ARGUMENT,
                        "the operation names " + op.entry + " twice; each entry once");
            }
            entries.add(op.entry);
            owed = higher(higher(owed, op.durability), op.type.durability());
        }
        catchUp(traceId);
        gate.readLock().lock();
        try {
            if (!inSync() || !isSequencer()) {
                throw new ProtoException(ProtoException.UNAVAILABLE,
                        "the record store is not in sync with its journal; retry");
            }
            try (EntryLocks.Hold held = locks.lockEntries(entries)) {
                return commit(ops, owed, traceId);
            }
        } finally {
            releaseShared();
        }
    }

    /**
     * Purges every soft deletion past its type's grace (stratum#89): removes the row for good, through the write
     * path, so the purge is one journal line acked by W members like any write, applied to the maps only then,
     * and kept by every later replay and every reign's baseline. The grace runs from the deletion's stamp (the
     * store's time at the row's last flagged write), and a row is purged only once the store's time (D5) has
     * reached its deadline: the same rule that hides it, never the wall clock.
     *
     * <p>Only stamped rows are read (every soft deletion has a stamp, {@value #DELETED_AT_MAP}). A purge hides
     * its row like any hiding answer, so before any purge the sweep holds the journal's clock floor at its
     * latest deadline and publishes it to {@value #META_MAP} ({@link #holdUpTo}): another member, whatever its
     * own clock says, then finds the purge's change expired and never hands the row's bytes on. Each row is its
     * own conditional delete ({@link WriteOp#purge}), decided again under the entry's lock, at the write's own
     * time in ticket order, against the row and revision this sweep read, so a row that changed since (an
     * undelete decided before its deadline) is kept. Only a row in the maps is a candidate, and the maps hold
     * only acked writes.
     *
     * <p>Runs on the sequencer while it is in sync with a journal, and only if some type has a grace; otherwise
     * it does nothing. Throws UNAVAILABLE when the floor cannot be held or published (nothing is purged) or a
     * purge is not acked (the store then replays, which decides that purge); the next sweep goes on.
     *
     * @return how many rows it purged
     */
    public int purgeExpired() throws ProtoException {
        if (!localJournal || !isSequencer() || !inSync()
                || types.all().stream().noneMatch(RecordType::hasDeletionGrace)) {
            return 0;
        }
        record Candidate(RecordType type, String mapKey, long deadline) { }
        List<Candidate> expired = new ArrayList<>();
        long now = 0;
        long latest = 0;
        for (Map.Entry<String, Long> e : stamps.entrySet()) {
            int cut = e.getKey().indexOf('\u0000');
            RecordType type = cut < 0 ? null : types.byName(e.getKey().substring(0, cut));
            long deadline = type == null ? 0 : type.stampDeadline(e.getValue());
            if (deadline == 0) {
                continue;
            }
            if (now == 0) {
                now = clock();
            }
            if (now >= deadline) {
                expired.add(new Candidate(type, e.getKey().substring(cut + 1), deadline));
                latest = Math.max(latest, deadline);
            }
        }
        if (expired.isEmpty()) {
            return 0;
        }
        // trace: unrelated: the sequencer's purge sweep is background work no request causes
        long covered = holdUpTo(latest, "");
        int purged = 0;
        for (Candidate c : expired) {
            Message row = map(c.type()).get(c.mapKey());
            if (c.deadline() > covered || row == null) {
                continue;
            }
            Long revision = revisions.get(c.type().fullName() + '\u0000' + c.mapKey());
            try {
                // trace: unrelated: the sequencer's purge sweep is background work no request causes
                applyHere(List.of(WriteOp.purge(c.type(), c.type().keyOf(row), revision == null ? 0 : revision)),
                        c.type().durability(), "");
                purged++;
            } catch (ProtoException refused) {
                if (refused.getCode() != ProtoException.ABORTED) {
                    throw refused;
                }
                // The row changed after this sweep read it: it is kept, and a later sweep looks again.
            }
        }
        return purged;
    }

    private static Durability higher(Durability a, Durability b) {
        if (b == null || b == Durability.UNRECOGNIZED) {
            return a;
        }
        return b.getNumber() > a.getNumber() ? b : a;
    }

    /** Steps 2-5 of a write, with every entry it touches locked; its append carries the write's {@code traceId}. */
    private Query.RecordApplyResponse commit(List<WriteOp> ops, Durability owed, String traceId)
            throws ProtoException {
        return commit(ops, owed, traceId, 0);
    }

    /**
     * {@link #commit(List, Durability, String)}, answering only once the journal
     * holds a clock floor of at least {@code holdTime} (0 for none): the time a
     * decision this answer reveals was taken at (D5). With no ops it writes
     * nothing else, and answers once every write that took its turn before it
     * has been applied.
     */
    private Query.RecordApplyResponse commit(List<WriteOp> ops, Durability owed, String traceId, long holdTime)
            throws ProtoException {
        List<Stored> current = new ArrayList<>(ops.size());
        for (WriteOp op : ops) {
            current.add(readRow(op.type, op.entry, op.expectedRevision != null));
        }

        boolean logged = owed != Durability.DURABILITY_MEMORY;
        // A MEMORY write is not appended, but a floor it needs raised is, at LOCAL.
        Durability appendedAt = logged ? owed : Durability.DURABILITY_LOCAL;
        if (logged) {
            redo.admit(bound(ops, appendedAt, traceId));
        }
        boolean appended;
        long ticket;
        long seq = 0;
        long firstRevision;
        long floorAtTurn;
        ProtoException expired = null;
        long[] deletedAt = new long[ops.size()];
        CompletableFuture<Void> acked;
        List<RedoChange> redoChanges = new ArrayList<>(ops.size());
        synchronized (order) {
            long now = 0;
            if (localJournal) {
                // The write's time (D5), read in ticket order: a write that takes its turn
                // after a read hid a row reads at least that read's time, so it cannot
                // bring the row back. Only a sequencer over a journal stamps or expires
                // anything: over the in-memory test log nothing is stamped, so nothing
                // expires there.
                now = clock();
            }
            for (int i = 0; i < ops.size(); i++) {
                WriteOp op = ops.get(i);
                Stored row = current.get(i);
                long deadline = row == null ? 0 : op.type.deletionDeadline(row.row, row.deletedAtMs);
                // Another namespace's row answers as a live row would (check refuses it), so
                // that caller learns nothing about its deletion: not from the answer, and not
                // from a wait for or an append of the floor.
                boolean foreign = row != null && !op.namespace.isEmpty()
                        && !op.namespace.equals(op.type.namespaceOf(row.row));
                if (op.purge) {
                    // Decided here, against the row as it stands under the entry's lock and at this write's
                    // time in ticket order (D5): the sweep's reads were not one atomic state, and an undelete
                    // decided before the deadline may have been applied since. Once its line is acked the journal
                    // holds a clock floor at or past `now` (on that line or an earlier one), so it never holds
                    // the purge without the deadline.
                    if (row == null || row.revision != op.expectedRevision || deadline == 0 || now < deadline) {
                        throw new ProtoException(ProtoException.ABORTED,
                                op.entry + " is no longer the soft deletion past its deadline the purge found");
                    }
                    continue;
                }
                if (localJournal && deadline > 0 && now >= deadline && !foreign) {
                    // A hidden row takes no write before it is purged: no undelete and no
                    // rewrite. Decided before the op's own condition, so no other answer
                    // describes the hidden row. The refusal reveals the expiry, so it
                    // waits for the floor.
                    holdTime = Math.max(holdTime, deadline);
                    if (expired == null) {
                        expired = expiredRefusal(op, i, ops.size());
                    }
                    continue;
                }
                if (expired == null) {
                    check(op, row == null ? null : row.row, i, ops.size());
                    checkUnchanged(op, row, i, ops.size());
                }
                if (localJournal && op.type.durability() != Durability.DURABILITY_MEMORY
                            && op.item != null && op.type.isDeleted(op.item)) {
                    // Every flagged write stamps the store's time, never a caller's updated_at:
                    // spec.proto measures deleted_max_age_seconds from the delete write's
                    // (spec.store_epoch), the row's last write, so a row written again while
                    // deleted keeps its full grace from that write.
                    deletedAt[i] = now;
                }
            }
            List<WriteOp> writing = expired == null ? ops : List.of();
            ticket = nextTicket++;
            firstRevision = nextRevision;
            nextRevision += writing.size();
            for (int i = 0; i < writing.size(); i++) {
                WriteOp op = writing.get(i);
                RedoChange.Builder c = RedoChange.newBuilder()
                        .setRecordType(op.type.fullName())
                        .setKey(op.entry.key())
                        .setRevision(firstRevision + i);
                if (op.kind == WriteOp.Kind.DELETE) {
                    c.setOp(RedoOp.REDO_OP_DELETE);
                } else {
                    c.setOp(RedoOp.REDO_OP_PUT).setValue(op.item.toByteString()).setDeletedAtMs(deletedAt[i]);
                }
                redoChanges.add(c.build());
            }
            List<RedoChange> toAppend = logged ? redoChanges : new ArrayList<>(1);
            if (nextRevision - 1 > revisionFloor) {
                // Raised in the same append, so the write is answered only once its
                // revisions are under a floor in the log. A later write within the
                // floor answers after this one (its turn), so only if this was acked.
                revisionFloor = nextRevision - 1 + REVISION_FLOOR_STEP;
                toAppend.add(RedoChange.newBuilder()
                        .setRecordType(REVISION_FLOOR_TYPE)
                        .setKey(REVISION_FLOOR_KEY)
                        .setOp(RedoOp.REDO_OP_PUT)
                        .setRevision(revisionFloor)
                        .build());
            }
            // The clock floor rides on every local append that happens anyway, and is
            // appended alone only for a decision that needs it. Every append before
            // this turn's is acked by the time this one answers, so the journal then
            // holds at least floorAtTurn.
            if (localJournal && now > appendedClockFloor
                    && (!toAppend.isEmpty() || holdTime > appendedClockFloor)) {
                appendedClockFloor = now;
                toAppend.add(RedoChange.newBuilder()
                        .setRecordType(CLOCK_FLOOR_TYPE)
                        .setKey(CLOCK_FLOOR_KEY)
                        .setOp(RedoOp.REDO_OP_PUT)
                        .setDeletedAtMs(now)
                        .build());
            }
            floorAtTurn = appendedClockFloor;
            appended = !toAppend.isEmpty();
            if (appended) {
                seq = nextSeq++;
                acked = redo.append(RedoAppend.newBuilder()
                        .setSeq(seq)
                        .addAllChanges(toAppend)
                        .setDurability(appendedAt)
                        .setTraceId(traceId)
                        .build());
            } else {
                acked = CompletableFuture.completedFuture(null);
            }
        }

        Exception ackFailure = null;
        try {
            acked.get(ackTimeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException | ExecutionException | TimeoutException | CancellationException e) {
            // The append may or may not be in the log. Nothing is applied, and the
            // store replays (applying it if it is there) before it writes again.
            ackFailure = e;
        }

        // Every assigned ticket must finish in order. Cancellation cannot skip
        // an acked change and let a later write advance APPLIED_SEQ past it.
        boolean interrupted = awaitTurn(ticket);
        try {
            if (ackFailure != null) {
                throw refusal(ackFailure, seq, appendedAt);
            }
            if (!inSync) {
                // An earlier write was refused. Replay decides both outcomes.
                throw new ProtoException(ProtoException.UNAVAILABLE, "an earlier write was refused and the store"
                        + " replays before it applies more; this write's outcome is decided by that replay");
            }
            if (expired != null) {
                // Nothing was written; the floor the refusal depends on is in the journal.
                if (appended) {
                    meta.set(APPLIED_SEQ, seq);
                }
                ackedClockFloor = Math.max(ackedClockFloor, floorAtTurn);
                oweClockFloor();
                throw expired;
            }
            if (localIndex != null && logged) {
                try {
                    localIndex.stage(redoChanges);
                    localIndex.publish();
                } catch (RuntimeException failure) {
                    throw new ProtoException(ProtoException.UNAVAILABLE,
                            "local index publication failed after journal force; read back before retry", failure);
                }
            }
            List<ChangeFeed.Change> out = new ArrayList<>(ops.size());
            Query.RecordApplyResponse.Builder response = Query.RecordApplyResponse.newBuilder();
            Query.RecordDurability level = Query.RecordDurability.forNumber(owed.getNumber());
            for (int i = 0; i < ops.size(); i++) {
                WriteOp op = ops.get(i);
                long revision = firstRevision + i;
                String key = op.entry.mapKey();
                if (op.kind == WriteOp.Kind.DELETE) {
                    Stored old = current.get(i);
                    map(op.type).delete(key);
                    revisions.delete(revisionKey(op.entry));
                    stamps.delete(revisionKey(op.entry));
                    // A purge's change carries the expired row's deadline, which its time has reached, so the
                    // feed never hands the row's bytes on: a watch that reaches it relists, without the row.
                    out.add(new ChangeFeed.Change(op.type.fullName(), key, ChangeFeed.Kind.DELETE,
                            op.type.namespaceOf(old.row), old.row.toByteArray(), revision,
                            op.type.deletionDeadline(old.row, old.deletedAtMs)));
                } else {
                    map(op.type).set(key, op.item);
                    revisions.set(revisionKey(op.entry), revision);
                    if (logged) {
                        keepStamp(revisionKey(op.entry), deletedAt[i]);
                    }
                    out.add(new ChangeFeed.Change(op.type.fullName(), key,
                            current.get(i) == null ? ChangeFeed.Kind.ADD : ChangeFeed.Kind.MODIFY,
                            op.namespace, op.item.toByteArray(), revision,
                            op.type.deletionDeadline(op.item, deletedAt[i])));
                }
                response.addResults(Query.RecordWriteResult.newBuilder()
                        .setRevision(revision)
                        .setDurability(level));
            }
            if (appended) {
                meta.set(APPLIED_SEQ, seq);
            }
            ackedClockFloor = Math.max(ackedClockFloor, floorAtTurn);
            if (holdTime > 0) {
                oweClockFloor();
            }
            if (!ops.isEmpty()) {
                meta.set(LAST_REVISION, firstRevision + ops.size() - 1);
                changes.publish(new ChangeFeed.Committed(out));
            }
            return response.build();
        } catch (RuntimeException failure) {
            if (failure != expired) {
                // A missing ack or a partial apply requires replay before a later
                // ticket can commit. Even a failed stream reset must retire this turn.
                inSync = false;
                redo.reset();
            }
            throw failure;
        } finally {
            endTurn(ticket);
            if (interrupted || ackFailure instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Op {@code i}'s refusal on a row whose soft deletion has expired. It reads
     * as absent wherever absent is an answer (Get answers NOT_FOUND); a PUT or
     * InsertIfAbsent, which would otherwise create the row, is refused until the
     * purge.
     */
    private static ProtoException expiredRefusal(WriteOp op, int i, int n) {
        String at = n == 1 ? "" : "op " + i + ": ";
        if (op.kind == WriteOp.Kind.PUT || op.kind == WriteOp.Kind.INSERT_IF_ABSENT) {
            return new ProtoException(ProtoException.FAILED_PRECONDITION, at + op.entry
                    + "'s deletion has expired; it takes no write until it is purged");
        }
        return new ProtoException(ProtoException.NOT_FOUND, at + op.entry + " not found");
    }

    /**
     * Returns once the journal holds a clock floor of at least {@code deadline},
     * so a row hidden at that time stays hidden across a restart (D5). It also
     * means every write that took its ticket before that floor was acked has
     * been applied, and every later write reads a time at or past the deadline
     * (writes read the clock in ticket order). The caller holds the gate shared.
     */
    private void holdTime(long deadline, String traceId) throws ProtoException {
        if (deadline <= ackedClockFloor) {
            oweClockFloor();
            return;
        }
        if (!inSync() || !isSequencer()) {
            throw new ProtoException(ProtoException.UNAVAILABLE,
                    "the record store is not in sync with its journal; retry");
        }
        commit(List.of(), Durability.DURABILITY_LOCAL, traceId, deadline);
    }

    /**
     * A hiding answer relies on a deadline the acked floor covers: the floor is published before the answer
     * goes out ({@link #publishClockFloor}), at once, or by a thread holding the gate at its outermost release
     * ({@link #settleOwedFloor}). Throws UNAVAILABLE, in place of the answer, if it cannot be.
     */
    private void oweClockFloor() {
        if (holdsGate()) {
            owedHere.get()[0] = true;
        } else {
            publishClockFloor();
        }
    }

    private boolean holdsGate() {
        return gate.getReadHoldCount() > 0 || gate.isWriteLockedByCurrentThread();
    }

    /** Releases a shared hold of the gate, then publishes a floor owed under it ({@link #settleOwedFloor}). */
    private void releaseShared() {
        gate.readLock().unlock();
        settleOwedFloor();
    }

    /** Releases the exclusive gate, then publishes a floor owed under it ({@link #settleOwedFloor}). */
    private void releaseExclusive() {
        gate.writeLock().unlock();
        settleOwedFloor();
    }

    /**
     * Once this thread holds no part of the gate, publishes the floor a hiding answer it gives owes
     * ({@link #oweClockFloor}), before that answer goes out. A thread that hid nothing makes no call.
     */
    private void settleOwedFloor() {
        if (holdsGate()) {
            return;
        }
        boolean[] owed = owedHere.get();
        if (owed[0]) {
            owed[0] = false;
            publishClockFloor();
        }
    }

    /**
     * Raises {@value #CLOCK_FLOOR} to the acked clock floor, which covers every deadline a hiding answer here
     * relies on: another member's time is floored there, so it no longer shows a row hidden by it (D5). Only
     * the acked floor is ever published. It reads {@value #CLOCK_FLOOR} every time, so a floor the map lost is
     * published again. Never called holding the gate. Throws UNAVAILABLE if {@value #CLOCK_FLOOR} refuses:
     * the hiding answer then fails in its place, and its retry publishes again.
     */
    private void publishClockFloor() {
        try {
            raiseMetaFloor(ackedClockFloor);
        } catch (RuntimeException x) {
            throw new ProtoException(ProtoException.UNAVAILABLE, "the clock floor that hides a row could not be"
                    + " published to " + META_MAP + "; retry", x);
        }
    }

    /** Raises {@value #CLOCK_FLOOR} to at least {@code floor}; it never lowers it. */
    private void raiseMetaFloor(long floor) {
        while (true) {
            Long current = meta.get(CLOCK_FLOOR);
            if (current != null && current >= floor) {
                return;
            }
            if (current == null ? meta.putIfAbsent(CLOCK_FLOOR, floor) == null
                    : meta.replace(CLOCK_FLOOR, current, floor)) {
                return;
            }
        }
    }

    /** The highest clock floor this member knows the journal holds. */
    private long journalClockFloor() {
        long known = ackedClockFloor;
        if (!isSequencer()) {
            Long published = meta.get(CLOCK_FLOOR);
            if (published != null) {
                known = Math.max(known, published);
            }
        }
        return known;
    }

    /**
     * The latest time, at most {@code deadline}, that the sequencer's time has
     * reached and the journal's clock floor holds: a row whose deadline is at most
     * the answer may be hidden, and stays hidden across any restart or reign (D5).
     * The sequencer's time decides, since only it is journalled: another member
     * asks the sequencer. The caller may hold the gate shared (a watch's snapshot
     * does), never exclusively.
     */
    long holdUpTo(long deadline, String traceId) throws ProtoException {
        if (deadline <= ackedClockFloor) {
            // A floor that rode on a write, or that this member acked as an earlier sequencer, may not be
            // published yet; another member's time needs it.
            oweClockFloor();
            return deadline;
        }
        if (isSequencer()) {
            // Only the acked floor holds a deadline here: an appended one may still be refused.
            return holdUpToHere(deadline, traceId);
        }
        Long published = meta.get(CLOCK_FLOOR);
        if (published != null && deadline <= published) {
            return deadline;
        }
        byte[] reply = forward(SequencerCall.hold(deadline, traceId));
        try {
            return RedoChange.parseFrom(reply).getDeletedAtMs();
        } catch (InvalidProtocolBufferException e) {
            throw new ProtoException(ProtoException.INTERNAL, "sequencer reply: " + e.getMessage(), e);
        }
    }

    private long holdUpToHere(long deadline, String traceId) throws ProtoException {
        gate.readLock().lock();
        try {
            requireReadable();
            long held = Math.min(clock(), deadline);
            holdTime(held, traceId);
            return held;
        } finally {
            releaseShared();
        }
    }

    /**
     * {@link #holdTime} for the change feed, before a watch end or a history cut acts on
     * {@code deadline}: those hide a row too, so the journal must keep the time they decided by.
     * Throws when the floor is not known to be kept: the sequencer cannot append it (it is not
     * in sync, or cannot be reached), the sequencer's time has not reached the deadline, or the
     * calling thread was interrupted while it waited. The feed then ends the watch without saying why.
     *
     * <p>The append runs on {@link #feedHolds}, not on the caller: the feed's caller is the watch
     * runtime's drain thread, which the runtime interrupts when the last watcher leaves, and an
     * interrupt during the local journal's write or force closes its channel (an interruptible
     * channel), leaving the journal unusable and, once its pending marker is written, in need of
     * recovery. An interrupted drain stops waiting; the append still completes. Holds queue on that
     * one thread.
     *
     * <p>A deadline the acked floor covers needs no append. The floor is still published before the watch
     * acts on it, on {@link #floorPublisher} (the drain makes no Hazelcast call), or, if the caller holds the
     * gate, at the gate's release; if it cannot be, the watch ends without saying why.
     *
     * <p>Otherwise the caller must not hold the gate: the append takes it on {@link #feedHolds}, behind any
     * replay queued for it, and that replay would wait for the caller. Such a call is refused.
     */
    private void holdExpiry(long deadline) {
        if (deadline <= ackedClockFloor) {
            if (holdsGate()) {
                oweClockFloor();
            } else {
                awaitFloorPublished();
            }
            return;
        }
        if (holdsGate()) {
            throw new IllegalStateException("the feed's floor wait was called holding the store's gate");
        }
        Future<?> held = feedHolds.submit(() -> {
            // trace: unrelated: a watch's feed carries no request's trace_id to the store
            if (holdUpTo(deadline, "") < deadline) {
                throw new ProtoException(ProtoException.UNAVAILABLE,
                        "the sequencer's time has not reached this change's deadline");
            }
        });
        try {
            held.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ProtoException(ProtoException.CANCELLED, "watch closed while the journal's floor was appended");
        } catch (ExecutionException e) {
            throw e.getCause() instanceof RuntimeException r ? r
                    : new ProtoException(ProtoException.INTERNAL, "the journal's floor append failed", e.getCause());
        }
    }

    /** Waits for {@link #publishClockFloor} on {@link #floorPublisher}; an interrupt stops the wait. */
    private void awaitFloorPublished() {
        Future<?> published = floorPublisher.submit(this::publishClockFloor);
        try {
            published.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ProtoException(ProtoException.CANCELLED, "watch closed while the clock floor was published");
        } catch (ExecutionException e) {
            throw e.getCause() instanceof RuntimeException r ? r
                    : new ProtoException(ProtoException.INTERNAL, "publishing the clock floor failed", e.getCause());
        }
    }

    /** Keeps a soft deletion's stamp with its row; a live row keeps none. */
    private void keepStamp(String revisionKey, long stampMs) {
        if (stampMs > 0) {
            stamps.set(revisionKey, stampMs);
        } else {
            stamps.delete(revisionKey);
        }
    }

    /**
     * The largest append {@code ops} could become: every seq, revision and
     * deletion stamp at their largest, a revision floor entry and a clock floor
     * entry. {@link RedoLog#admit} refuses the write on it before it takes a seq.
     */
    private static RedoAppend bound(List<WriteOp> ops, Durability at, String traceId) {
        RedoAppend.Builder b = RedoAppend.newBuilder().setSeq(Long.MAX_VALUE).setDurability(at).setTraceId(traceId);
        for (int i = 0; i < ops.size(); i++) {
            WriteOp op = ops.get(i);
            RedoChange.Builder c = RedoChange.newBuilder().setRecordType(op.type.fullName()).setKey(op.entry.key())
                    .setRevision(Long.MAX_VALUE);
            if (op.kind == WriteOp.Kind.DELETE) {
                c.setOp(RedoOp.REDO_OP_DELETE);
            } else {
                c.setOp(RedoOp.REDO_OP_PUT).setValue(op.item.toByteString()).setDeletedAtMs(Long.MAX_VALUE);
            }
            b.addChanges(c);
        }
        b.addChanges(RedoChange.newBuilder().setRecordType(REVISION_FLOOR_TYPE).setKey(REVISION_FLOOR_KEY)
                .setOp(RedoOp.REDO_OP_PUT).setRevision(Long.MAX_VALUE));
        b.addChanges(RedoChange.newBuilder().setRecordType(CLOCK_FLOOR_TYPE).setKey(CLOCK_FLOOR_KEY)
                .setOp(RedoOp.REDO_OP_PUT).setDeletedAtMs(Long.MAX_VALUE));
        return b.build();
    }

    // Called with the entry locked. A conditional write must observe the same
    // row and revision as Get, including after an idle eviction.
    private Stored indexedRow(RecordType type, String key) {
        requireReadable();
        try {
            return localIndex.get(type, key);
        } catch (RuntimeException failure) {
            inSync = false;
            throw new ProtoException(ProtoException.UNAVAILABLE, "local index read failed; recovery required", failure);
        }
    }

    private Stored readRow(RecordType type, EntryId id, boolean needRevision) {
        String key = id.mapKey();
        Message cached = map(type).get(key);
        if (localIndex == null || type.durability() == Durability.DURABILITY_MEMORY) {
            if (cached == null) {
                return null;
            }
            Long revision = needRevision ? revisions.get(revisionKey(id)) : null;
            Long stamp = localJournal && type.durability() != Durability.DURABILITY_MEMORY
                    ? stamps.get(revisionKey(id)) : null;
            return new Stored(cached, revision == null ? 0L : revision, stamp == null ? 0L : stamp);
        }
        Stored durable = indexedRow(type, key);
        String revisionKey = revisionKey(id);
        if (durable == null) {
            if (cached != null) {
                map(type).delete(key);
            }
            if (revisions.containsKey(revisionKey)) {
                revisions.delete(revisionKey);
            }
            return null;
        }
        if (durable.row.equals(cached) && Long.valueOf(durable.revision).equals(revisions.get(revisionKey))) {
            return durable;
        }
        map(type).set(key, durable.row);
        revisions.set(revisionKey, durable.revision);
        return durable;
    }

    /** Refuses op {@code i} unless its condition holds against {@code row}. */
    private static void check(WriteOp op, Message row, int i, int n) throws ProtoException {
        String at = n == 1 ? "" : "op " + i + ": ";
        // An entry held to another namespace is not this caller's to see, so it
        // answers as absent wherever "absent" is an answer.
        boolean foreign = row != null && !op.namespace.isEmpty()
                && !op.namespace.equals(op.type.namespaceOf(row));
        switch (op.kind) {
            case PUT:
                if (foreign) {
                    throw new ProtoException(ProtoException.PERMISSION_DENIED,
                            at + op.entry + " is held to another namespace");
                }
                return;
            case INSERT_IF_ABSENT:
                if (row != null) {
                    throw new ProtoException(ProtoException.ALREADY_EXISTS, at + op.entry + " already exists");
                }
                return;
            case REPLACE_IF_PRESENT:
            case REPLACE_IF_UNCHANGED:
            case DELETE:
                if (row == null || foreign) {
                    throw new ProtoException(ProtoException.NOT_FOUND, at + op.entry + " not found");
                }
                return;
            default:
                throw new ProtoException(ProtoException.INVALID_ARGUMENT, at + "unknown write " + op.kind);
        }
    }

    /**
     * ReplaceIfUnchanged's comparison, made against the stored revision as well
     * as the row; called with the entry locked.
     */
    private static void checkUnchanged(WriteOp op, Stored stored, int i, int n) throws ProtoException {
        if (op.kind != WriteOp.Kind.REPLACE_IF_UNCHANGED) {
            return;
        }
        String at = n == 1 ? "" : "op " + i + ": ";
        if (op.expectedRevision != null) {
            // Stored uses zero for a missing revision. Preserve the original map diagnostic.
            Long current = stored.revision == 0 ? null : stored.revision;
            if (current == null || current.longValue() != op.expectedRevision) {
                throw new ProtoException(ProtoException.ABORTED, at + op.entry + " changed: revision "
                        + current + ", expected " + op.expectedRevision);
            }
        } else if (op.expectedItem != null && !op.expectedItem.equals(stored.row)) {
            throw new ProtoException(ProtoException.ABORTED, at + op.entry + " changed: the stored row"
                    + " is not the expected one");
        }
    }

    private static ProtoException refusal(Exception e, long seq, Durability owed) {
        Throwable cause = e instanceof ExecutionException && e.getCause() != null ? e.getCause() : e;
        if (e instanceof TimeoutException) {
            return new ProtoException(ProtoException.UNAVAILABLE,
                    "the journal did not ack the write at " + owed + " in time; it was not applied", e);
        }
        Status s = cause instanceof StatusRuntimeException ? ((StatusRuntimeException) cause).getStatus() : null;
        String why = s != null ? s.getCode() + ": " + s.getDescription() : String.valueOf(cause.getMessage());
        return new ProtoException(ProtoException.UNAVAILABLE, "the journal did not ack the write at " + owed
                + " (seq " + seq + "): " + why + "; it was not applied", cause);
    }

    private boolean awaitTurn(long ticket) {
        boolean interrupted = false;
        synchronized (order) {
            while (turn != ticket) {
                try {
                    order.wait();
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
            // A notify racing with interrupt can return normally with the flag set.
            return Thread.interrupted() || interrupted;
        }
    }

    private void endTurn(long ticket) {
        synchronized (order) {
            turn = ticket + 1;
            order.notifyAll();
        }
    }

    // -----------------------------------------------------------------------
    // Point reads
    // -----------------------------------------------------------------------

    /** A stored row and its revision. */
    public static final class Stored {
        public final Message row;
        public final long revision;

        final long deletedAtMs;

        Stored(Message row, long revision, long deletedAtMs) {
            this.deletedAtMs = deletedAtMs;
            this.row = row;
            this.revision = revision;
        }
    }

    /**
     * The entry's row and revision, read with the entry locked on the
     * sequencer, so the pair is one committed state: a Get after a write's
     * answer sees it, and a Get during a write waits for its ack.
     *
     * @param namespace the namespace the read is held to; "" for a fleet-wide caller
     * @param traceId   the read request's trace_id, carried to the sequencer when forwarded
     * @throws ProtoException NOT_FOUND when absent or held to another namespace
     */
    public Stored get(String type, RedoKey key, String namespace, String traceId) throws ProtoException {
        if (!isSequencer()) {
            byte[] reply = forward(SequencerCall.get(type, key, namespace, traceId));
            try {
                RedoChange c = RedoChange.parseFrom(reply);
                RecordType t = types.byName(type);
                return new Stored(t.parse(c.getValue()), c.getRevision(), c.getDeletedAtMs());
            } catch (InvalidProtocolBufferException e) {
                throw new ProtoException(ProtoException.INTERNAL, "sequencer reply: " + e.getMessage(), e);
            }
        }
        return getHere(type, key, namespace, traceId);
    }

    Stored getHere(String type, RedoKey key, String namespace, String traceId) throws ProtoException {
        onSequencerWork.accept(traceId);
        long reign = requireReadable();
        RecordType t = types.byName(type);
        if (t == null) {
            throw new ProtoException(ProtoException.INVALID_ARGUMENT, "unknown record type " + type);
        }
        EntryId id = new EntryId(type, key);
        // Under a journal a Get may append the clock floor (holdTime), which needs the gate,
        // taken before the entry's lock as a write takes it.
        if (localJournal) {
            gate.readLock().lock();
        }
        try (EntryLocks.Hold held = locks.lockEntries(List.of(id))) {
            Stored current = readRow(t, id, true);
            // A loss of partitions after the check above may have taken the row: not NOT_FOUND (stratum#110 review).
            requireStillReadable(reign);
            Message row = current == null ? null : current.row;
            if (row == null || (namespace != null && !namespace.isEmpty() && !namespace.equals(t.namespaceOf(row)))) {
                throw new ProtoException(ProtoException.NOT_FOUND, id + " not found");
            }
            // A deletion past its type's grace reads as absent, before any purge, and
            // only once the journal's clock floor keeps it so across a restart (D5).
            // Unlike a page, a Get needs no recheck after holdTime: it holds the entry's
            // lock from readRow to its answer, and a write holds that lock from before it
            // takes its ticket until it is applied. So no write to this entry is ticketed
            // and unapplied while the row is read (an undelete decided before the
            // deadline has been applied by then), and none is ticketed before the answer;
            // holdTime waits only on turns that do not touch this entry, so it cannot
            // wait on this lock. The argument needs Get and every write to take their
            // entry locks from one EntryLocks, in one JVM: the sequencer's (non-sequencer
            // members forward both here).
            long deadline = t.deletionDeadline(row, current.deletedAtMs);
            if (deadline > 0 && clock() >= deadline) {
                holdTime(deadline, traceId);
                throw new ProtoException(ProtoException.NOT_FOUND, id + " not found");
            }
            return current;
        } finally {
            if (localJournal) {
                releaseShared();
            }
        }
    }

    // The store's time (D5). Guarded by clockLock.
    private final Object clockLock = new Object();
    /** The highest time {@link #clock} has answered. */
    private long clockFloor;
    /** Whether the store's time has a start: a replayed floor, or a first reading. */
    private boolean clockStarted;
    /** The monotonic time of the last reading. */
    private long lastMono;
    /**
     * How far the store's time may still run ahead of the monotonic clock, in hundredths of a
     * millisecond (so a small catch-up rate accrues between close readings): at most 100 × clockMaxForwardMs.
     */
    private long slack;

    /**
     * The store's time for deletion stamps, expiry and the journal's clock floor
     * (D5): max(floor, now), with a forward jump of now bounded as below, and
     * reading it raises the floor to that time. A clock
     * stepped back cannot revive a hidden row or shorten a new stamp's grace, and
     * a stamp taken during a forward jump holds the floor at least that high.
     *
     * <p>One forward jump moves it only so far. Between two readings the store's
     * time may advance by the monotonic time between them plus a slack, which a
     * jump spends. Real time refills the slack at {@link #clockCatchUpPercent} of
     * the monotonic time, up to {@link #clockMaxForwardMs}, and a start has none.
     * So a wildly future wall clock moves the floor (and every later stamp) at
     * most that bound past real time at once, and then lets it run at most that
     * percentage faster than real time while it lasts; once the clock is
     * corrected, real time overtakes the floor. A restart begins at the journal's
     * floor, so a store restarted after a downtime runs behind the wall clock and
     * catches up at that same rate: it expires late meanwhile, and a grace runs
     * at most that percentage short. Restarts add no slack, however often a store
     * restarts. Downtime and a jump look the same without an outside reference,
     * so the rate trades one against the other. A new journal has no floor, so
     * its first reading is believed. The monotonic clock does not count a
     * suspended host, so a jump after a suspend is caught up the same way.
     *
     * <p>Only the sequencer's time is journalled. Another member's time is also
     * floored at {@value #CLOCK_FLOOR}, which the sequencer publishes before it
     * answers anything that hides a row, so no member shows a row that was hidden;
     * which rows such a member hides is still the sequencer's to decide
     * ({@link #holdUpTo}).
     */
    private long clock() {
        long now = nowMs.getAsLong();
        if (now <= 0) {
            throw new ProtoException(ProtoException.UNAVAILABLE, "invalid store deletion clock");
        }
        // Another member's time is never behind a floor the sequencer hid a row by.
        long journal = isSequencer() ? 0 : journalClockFloor();
        synchronized (clockLock) {
            long mono = monoMs.getAsLong();
            if (!clockStarted) {
                startAt(Math.max(now, journal), mono);
                return clockFloor;
            }
            clockFloor = Math.max(clockFloor, journal);
            long elapsed = Math.max(0, mono - lastMono);
            lastMono = mono;
            slack = Math.min(100 * clockMaxForwardMs, slack + elapsed * clockCatchUpPercent);
            long time = Math.min(now, clockFloor + elapsed + slack / 100);
            if (time > clockFloor) {
                slack -= 100 * Math.max(0, time - clockFloor - elapsed);
                clockFloor = time;
            }
            return clockFloor;
        }
    }

    /**
     * Starts the store's time at the journal's clock floor after a replay (none: 0),
     * or raises it to that floor when it has already started: a replay in the same
     * process keeps the time this store has kept, and a reading taken before the
     * first replay never holds it below the floor. No path reads the time before a
     * local journal's first replay today (every read, write and watch waits for the
     * store to be readable). Such a reading would still start the time at the wall
     * clock, unbounded, so a reader added before the first replay must not call
     * clock().
     */
    private void startClock(long journalFloor) {
        synchronized (clockLock) {
            if (clockStarted) {
                clockFloor = Math.max(clockFloor, journalFloor);
            } else if (journalFloor > 0) {
                startAt(journalFloor, monoMs.getAsLong());
            }
        }
    }

    // No slack at a start: only real time in this process refills it, so restarts
    // add nothing, however often a store restarts.
    private void startAt(long time, long mono) {
        clockStarted = true;
        clockFloor = Math.max(clockFloor, time);
        lastMono = mono;
        slack = 0;
    }

    // -----------------------------------------------------------------------
    // Forwarding to the sequencer
    // -----------------------------------------------------------------------

    private byte[] forward(SequencerCall call) throws ProtoException {
        Member sequencer = hz.getCluster().getMembers().iterator().next();
        SequencerCall.Reply reply;
        try {
            Future<SequencerCall.Reply> f = hz.getExecutorService(SEQUENCER_EXECUTOR).submitToMember(call, sequencer);
            reply = f.get(ackTimeoutMs * 2, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ProtoException(ProtoException.CANCELLED, "interrupted forwarding to the sequencer", e);
        } catch (ExecutionException | TimeoutException | RuntimeException e) {
            throw new ProtoException(ProtoException.UNAVAILABLE,
                    "the store's sequencer " + sequencer.getAddress() + " did not answer: " + e.getMessage(), e);
        }
        // Outside the try: the sequencer's own refusal (ALREADY_EXISTS, ...) is the
        // answer, not a failure to reach it.
        return reply.unwrap();
    }

    /** A write or point read sent to the sequencer member. */
    static final class SequencerCall implements Callable<SequencerCall.Reply>, Serializable, HazelcastInstanceAware {
        private static final long serialVersionUID = 1L;

        /** The sequencer's answer: the reply's bytes, or the refusal it threw. */
        static final class Reply implements Serializable {
            private static final long serialVersionUID = 1L;
            final byte[] bytes;
            final int code;
            final String message;

            Reply(byte[] bytes, int code, String message) {
                this.bytes = bytes;
                this.code = code;
                this.message = message;
            }

            byte[] unwrap() throws ProtoException {
                if (code != 0) {
                    throw new ProtoException(code, message);
                }
                return bytes;
            }
        }

        private final boolean isApply;
        private final byte[] payload;
        private final WriteOp.Forwarded write;
        private final String namespace;
        /** A point read or single write's trace_id; an Apply carries its own. */
        private final String traceId;
        /** For {@link #hold}: the deadline to hold the clock floor up to; 0 for any other call. */
        private final long holdUpTo;
        private transient HazelcastInstance hz;

        private SequencerCall(boolean isApply, byte[] payload, String namespace, String traceId, WriteOp.Forwarded write) {
            this(isApply, payload, namespace, traceId, write, 0);
        }

        private SequencerCall(boolean isApply, byte[] payload, String namespace, String traceId, WriteOp.Forwarded write,
                              long holdUpTo) {
            this.isApply = isApply;
            this.payload = payload;
            this.write = write;
            this.namespace = namespace;
            this.traceId = traceId;
            this.holdUpTo = holdUpTo;
        }

        static SequencerCall apply(Query.RecordApplyRequest request) {
            return new SequencerCall(true, request.toByteArray(), "", "", null);
        }

        static SequencerCall write(WriteOp op, String traceId) {
            // An older sequencer sees an empty Apply and refuses it.
            return new SequencerCall(true, new byte[0], "", traceId, op.forSequencer());
        }

        static SequencerCall get(String type, RedoKey key, String namespace, String traceId) {
            byte[] entry = RedoChange.newBuilder().setRecordType(type).setKey(key).build().toByteArray();
            return new SequencerCall(false, entry, namespace, traceId, null);
        }

        /** {@link #holdUpTo} on the sequencer; it answers the time it held in {@code deleted_at_ms}. */
        static SequencerCall hold(long deadline, String traceId) {
            // An older sequencer sees a Get of no type and refuses it.
            return new SequencerCall(false, new byte[0], "", traceId, null, deadline);
        }

        @Override
        public void setHazelcastInstance(HazelcastInstance hz) {
            this.hz = hz;
        }

        @Override
        public Reply call() {
            RecordStore store = (RecordStore) hz.getUserContext().get(USER_CONTEXT_KEY);
            try {
                if (store == null || !store.isSequencer()) {
                    throw new ProtoException(ProtoException.UNAVAILABLE,
                            "this member is no longer the store's sequencer; retry");
                }
                if (write != null) {
                    return new Reply(store.writeHere(write.decode(store.types), traceId).toByteArray(), 0, null);
                }
                if (isApply) {
                    return new Reply(store.applyHere(Query.RecordApplyRequest.parseFrom(payload)).toByteArray(), 0, null);
                }
                if (holdUpTo > 0) {
                    long held = store.holdUpToHere(holdUpTo, traceId);
                    return new Reply(RedoChange.newBuilder().setDeletedAtMs(held).build().toByteArray(), 0, null);
                }
                RedoChange c = RedoChange.parseFrom(payload);
                Stored s = store.getHere(c.getRecordType(), c.getKey(), namespace, traceId);
                return new Reply(RedoChange.newBuilder().setValue(s.row.toByteString())
                        .setRevision(s.revision).setDeletedAtMs(s.deletedAtMs).build().toByteArray(), 0, null);
            } catch (ProtoException e) {
                return new Reply(null, e.getCode(), e.getMessage());
            } catch (InvalidProtocolBufferException e) {
                return new Reply(null, ProtoException.INVALID_ARGUMENT, e.getMessage());
            }
        }
    }

    /** Delivers what the sequencer publishes to this member's feed. */
    private static final class ChangeListener implements com.hazelcast.topic.ReliableMessageListener<ChangeFeed.Committed> {
        private final ChangeFeed feed;
        private long lastSequence = -1;

        ChangeListener(ChangeFeed feed) {
            this.feed = feed;
        }

        @Override
        public void onMessage(com.hazelcast.topic.Message<ChangeFeed.Committed> m) {
            ChangeFeed.Committed op = m.getMessageObject();
            if (op.reset) {
                feed.endAll("the record store was rebuilt from its journal; watch again");
            } else {
                feed.deliver(op);
            }
        }

        @Override
        public long retrieveInitialSequence() {
            return -1;
        }

        @Override
        public void storeSequence(long sequence) {
            if (lastSequence >= 0 && sequence != lastSequence + 1) {
                // A gap: this member missed committed operations, so no watch on it
                // may go on as if its stream were whole.
                feed.endAll("this member missed committed changes; watch again");
            }
            lastSequence = sequence;
        }

        @Override
        public boolean isLossTolerant() {
            return true;
        }

        @Override
        public boolean isTerminal(Throwable failure) {
            return false;
        }
    }

    public void shutdown() {
        try {
            changes.removeMessageListener(changesListener);
            hz.getUserContext().remove(USER_CONTEXT_KEY, this);
        } catch (RuntimeException ignored) {
            // The member is already down, and took both with it.
        }
        feed.endAll("the record store is shutting down");
        // Not shutdownNow: an interrupt would close the journal's channel mid-append.
        feedHolds.shutdown();
        floorPublisher.shutdown();
        try {
            if (localIndex != null) {
                gate.writeLock().lock();
                try {
                    inSync = false;
                    localIndex.close();
                } finally {
                    gate.writeLock().unlock();
                }
            }
        } finally {
            redo.close();
        }
    }

    /** Test seam: the sequencer's next seq. */
    long nextSeq() {
        synchronized (order) {
            return nextSeq;
        }
    }

    /**
     * Whether this member, as the sequencer, holds its place in the log; false
     * on a member that is not the sequencer.
     */
    public boolean inSync() {
        return inSync && !redo.wantsReplay();
    }
}
