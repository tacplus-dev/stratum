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
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Predicate;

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
 * A tenant's record store: its rows in memory, its writes made durable by the
 * redo service before they are applied.
 *
 * <h2>Where state lives</h2>
 * Rows are in one Hazelcast map per record type (the generated query plane
 * scans them), each entry's revision in {@value #REVISIONS_MAP}, and the
 * store's place in the redo log in {@value #META_MAP}. All of it is memory,
 * replicated across the members for availability. None of it is durable: the
 * redo log is (decisions: stratum-per-tenant-2026-10-25).
 *
 * <h2>The sequencer</h2>
 * The redo log is one sequence per tenant, and an append is refused unless its
 * seq follows the last one exactly, so the store has exactly one writer of it:
 * the oldest member of the cluster, the sequencer. Every write and every point
 * read runs there; another member forwards it ({@link SequencerCall}). The
 * entry locks are therefore JVM locks in the sequencer.
 *
 * <h2>A write</h2>
 * <ol>
 *   <li>Take the entries' locks, in canonical order ({@link EntryLocks}).</li>
 *   <li>Check every op's condition against the stored entries: InsertIfAbsent
 *       on a present entry is ALREADY_EXISTS, ReplaceIfUnchanged on a changed one
 *       ABORTED, ReplaceIfUnchanged or Delete on an absent one NOT_FOUND. One
 *       failure refuses the whole operation and nothing is written.</li>
 *   <li>Assign the revisions and the next seq, and append the operation to the
 *       redo at the level it is owed: the highest of its types' levels and what
 *       it asked for. A MEMORY write is not appended. Revisions past the log's
 *       revision floor ({@link #REVISION_FLOOR_TYPE}) raise it in the same
 *       append, or, for a MEMORY write, in an append of the floor alone.</li>
 *   <li>Wait for the redo's ack at that level. No ack in time, a refusal or an
 *       unreachable redo refuses the write (UNAVAILABLE): nothing is applied and
 *       nothing is published, and the store replays before it writes again.</li>
 *   <li>Apply it to the maps, in seq order, publish it to the change feed, and
 *       answer.</li>
 * </ol>
 * Nothing reads or watches a write before its ack, because nothing is in the
 * maps or the feed before it.
 *
 * <h2>Start</h2>
 * Every start replays the tenant from the redo ({@link #catchUp}): the snapshot,
 * then the tail. Reads and writes are refused (UNAVAILABLE) until it has. A
 * member that becomes the sequencer replays too, applying only what the store
 * has not applied yet, so a write the old sequencer appended but never applied
 * is not lost: the log is the database. The next revision continues above the
 * highest one replayed, the revision floor included, so above every revision
 * ever handed out (stratum#82).
 */
public final class RecordStore {

    private static final Logger log = LoggerFactory.getLogger(RecordStore.class);

    /** Each entry's revision, keyed by {@link #revisionKey}. */
    public static final String REVISIONS_MAP = "stratum.revisions";
    /** The store's place in the redo log and whether it has replayed. */
    public static final String META_MAP = "stratum.meta";
    /** Applied operations, published by the sequencer in commit order. */
    public static final String CHANGES_TOPIC = "stratum.changes";
    /** Writes and point reads forwarded to the sequencer. */
    public static final String SEQUENCER_EXECUTOR = "stratum.sequencer";

    static final String APPLIED_SEQ = "applied_seq";
    static final String LAST_REVISION = "last_revision";
    static final String REPLAYED = "replayed";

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

    private static final String USER_CONTEXT_KEY = "stratum.record-store";

    private final HazelcastInstance hz;
    private final RecordTypes types;
    private final RedoLog redo;
    private final LocalRecordIndex localIndex;
    private volatile long ackTimeoutMs;
    private final EntryLocks locks;
    private final Consumer<String> onSequencerWork;
    private final LongSupplier nowMs;
    private final ChangeFeed feed = new ChangeFeed();
    private final IMap<String, Long> revisions;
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
    private long recoveredThrough;
    private long nextTicket;
    private long turn;
    private volatile boolean inSync;
    private volatile boolean readable;

    public RecordStore(HazelcastInstance hz, RecordTypes types, RedoLog redo, Duration ackTimeout) {
        this(hz, types, redo, ackTimeout, new EntryLocks());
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
        this.nowMs = nowMs;
        this.hz = hz;
        this.types = types;
        this.redo = redo;
        this.localIndex = redo instanceof LocalRedoLog local ? local.newIndex(types) : null;
        this.ackTimeoutMs = ackTimeout.toMillis();
        this.locks = locks;
        this.onSequencerWork = onSequencerWork;
        this.revisions = hz.getMap(REVISIONS_MAP);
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

    /** How long a write waits for the redo's ack before it is refused. */
    public void setAckTimeout(Duration ackTimeout) {
        this.ackTimeoutMs = ackTimeout.toMillis();
    }

    public RecordTypes types() { return types; }

    public ChangeFeed feed() { return feed; }

    /** Whether this member is the one that writes the redo log. */
    public boolean isSequencer() {
        Set<Member> members = hz.getCluster().getMembers();
        return !members.isEmpty() && members.iterator().next().localMember();
    }

    /** Local reads also require a completely rebuilt, synchronized index. */
    public boolean readable() {
        return (localIndex == null || inSync) && hasReplayed();
    }

    /** Whether this member or a prior sequencer has finished the first replay. */
    private boolean hasReplayed() {
        if (!readable) {
            Long r = meta.get(REPLAYED);
            readable = r != null && r == 1L;
        }
        return readable;
    }

    /** UNAVAILABLE until {@link #readable}. */
    public void requireReadable() throws ProtoException {
        if (!readable()) {
            throw new ProtoException(ProtoException.UNAVAILABLE,
                    "the record store has not replayed its tenant from the redo service yet");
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
     * Keep the check and snapshot in the same replay generation.
     */
    public long watchRevision(long fromRevision, LongSupplier snapshot) {
        if (localIndex == null) {
            return snapshot.getAsLong();
        }
        gate.readLock().lock();
        try {
            requireReadable();
            if (fromRevision > 0 && fromRevision < recoveredThrough) {
                throw new ProtoException(ProtoException.OUT_OF_RANGE,
                        "watch predates local replay; request a fresh snapshot from revision zero");
            }
            return Math.max(recoveredThrough, snapshot.getAsLong());
        } finally {
            gate.readLock().unlock();
        }
    }

    /** Capture a namespace-free Watch snapshot with its revision from the same pinned reader. */
    public <T extends Message> long scanSnapshot(String name, Class<T> rowClass, List<T> snapshot) {
        AtomicLong cursor = new AtomicLong(feed.lastRevision(name));
        scan(name, rowClass, row -> true, snapshot::add, cursor);
        RecordType type = types.byName(name);
        if (localIndex == null || type.durability() == Durability.DURABILITY_MEMORY) {
            // Map-backed records retain their existing post-scan revision lookup.
            for (T row : snapshot) {
                cursor.accumulateAndGet(revision(name, type.keyOf(row)), Math::max);
            }
        }
        return cursor.get();
    }

    private <T extends Message> long scan(String name, Class<T> rowClass, Predicate<T> matches,
            Consumer<T> collect, AtomicLong cursor) {
        RecordType type = types.byName(name);
        if (type == null) {
            throw new ProtoException(ProtoException.INVALID_ARGUMENT, "unknown record type " + name);
        }
        Predicate<Message> visit = message -> {
            if (Thread.currentThread().isInterrupted() || io.grpc.Context.current().isCancelled()) {
                throw new ProtoException(ProtoException.CANCELLED, "record scan cancelled");
            }
            T row = rowClass.cast(message);
            if (!matches.test(row)) {
                return false;
            }
            collect.accept(row);
            return true;
        };
        if (localIndex != null) {
            gate.readLock().lock();
        }
        try {
            requireReadable();
            if (localIndex != null && type.durability() != Durability.DURABILITY_MEMORY) {
                try {
                    return localIndex.scan(type, current -> {
                        if (!visit.test(current.row)) {
                            return false;
                        }
                        if (cursor != null) {
                            cursor.accumulateAndGet(current.revision, Math::max);
                        }
                        return true;
                    });
                } catch (java.io.UncheckedIOException failure) {
                    inSync = false;
                    throw new ProtoException(ProtoException.UNAVAILABLE, "local index scan failed", failure);
                }
            }
            return map(type).values().stream().filter(visit).count();
        } catch (ProtoException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw new ProtoException(ProtoException.INTERNAL, "record scan failed", failure);
        } finally {
            if (localIndex != null) {
                gate.readLock().unlock();
            }
        }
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
     * entry replayed from the redo or written before this member joined.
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
     * @throws ProtoException UNAVAILABLE when the redo cannot be replayed
     */
    public void catchUp() throws ProtoException {
        // trace: unrelated: a start's or the keeper's replay, which no request causes
        catchUp("");
    }

    /** {@link #catchUp()} for the write whose {@code traceId} found the store out of sync. */
    private void catchUp(String traceId) throws ProtoException {
        if (!isSequencer() || inSync) {
            return;
        }
        gate.writeLock().lock();
        try {
            if (!isSequencer() || inSync) {
                return;
            }
            replayLocked(traceId);
        } finally {
            gate.writeLock().unlock();
        }
    }

    private void replayLocked(String traceId) throws ProtoException {
        long applied = meta.getOrDefault(APPLIED_SEQ, 0L);
        long lastRevision = meta.getOrDefault(LAST_REVISION, 0L);
        boolean fresh = applied == 0 && !hasReplayed();
        redo.reset();
        Replay r = new Replay(applied, fresh);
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
                    "replaying the tenant from the redo service failed: " + e.getMessage(), e);
        }
        synchronized (order) {
            nextSeq = r.lastSeq + 1;
            // r.maxRevision counts the revision floor's entry, which every revision
            // handed out before is at most, however much was compacted or not logged.
            nextRevision = Math.max(r.maxRevision, lastRevision) + 1;
            revisionFloor = nextRevision - 1;
            // Warm replay may retain unlogged rows. Only a cold start,
            // which loses those rows, takes the marker above the reserved
            // range. Keep that marker on retries before the next write.
            if (localIndex != null && revisionFloor > 0 && (fresh || recoveredThrough > revisionFloor)) {
                nextRevision++;
            }
            nextTicket = 0;
            turn = 0;
        }
        meta.set(APPLIED_SEQ, r.lastSeq);
        // Keep the derived snapshot marker out of the durable high-water
        // calculation. Replaying the same journal must yield the same marker.
        meta.set(LAST_REVISION, revisionFloor);
        meta.set(REPLAYED, 1L);
        recoveredThrough = nextRevision - 1;
        readable = true;
        inSync = true;
        log.info("replayed the tenant from the redo service in {} ms: log at seq {}, {} operation(s) applied"
                        + " (store had applied seq {}), next revision {}",
                System.currentTimeMillis() - started, r.lastSeq, r.appliedOps, applied, nextRevision);
    }

    /** One replay's progress. */
    private final class Replay {
        final long applied;
        final boolean fresh;
        long lastSeq;
        long maxRevision;
        long appliedOps;
        boolean inSnapshot = true;
        boolean resync;
        final Map<String, Set<String>> snapshotKeys = new HashMap<>();

        Replay(long applied, boolean fresh) {
            this.applied = applied;
            this.fresh = fresh;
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
            if (resync && !fresh) {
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
            if (!resync || fresh) {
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
                        }
                    }
                }
            }
        }

        private void noteRevisions(RedoReplayEntry e) {
            for (RedoChange c : e.getChangesList()) {
                maxRevision = Math.max(maxRevision, c.getRevision());
            }
        }

        private void apply(RedoReplayEntry e, boolean publish) {
            boolean reset = false;
            List<ChangeFeed.Change> out = new ArrayList<>();
            for (RedoChange c : e.getChangesList()) {
                maxRevision = Math.max(maxRevision, c.getRevision());
                RecordType t = types.byName(c.getRecordType());
                if (t == null) {
                    // A type this build no longer holds: its rows stay in the log.
                    continue;
                }
                EntryId id = new EntryId(t.fullName(), c.getKey());
                if (c.getOp() == RedoOp.REDO_OP_DELETE) {
                    Message old = map(t).remove(id.mapKey());
                    revisions.delete(revisionKey(id));
                    if (old != null) {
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
                        throw new IllegalStateException("redo entry seq " + e.getSeq() + " holds a "
                                + t.fullName() + " that does not parse", ex);
                    }
                    Message old = map(t).put(id.mapKey(), row);
                    revisions.set(revisionKey(id), c.getRevision());
                    out.add(new ChangeFeed.Change(t.fullName(), id.mapKey(),
                            old == null ? ChangeFeed.Kind.ADD : ChangeFeed.Kind.MODIFY,
                            t.namespaceOf(row), c.getValue().toByteArray(), c.getRevision()));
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
     * once the redo has acked it. Runs on the sequencer; any other member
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

    /** A single write from a client RPC, under that request's trace_id. */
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
        if (localIndex != null && owed == Durability.DURABILITY_REMOTE) {
            throw new ProtoException(ProtoException.FAILED_PRECONDITION, "local journal has no second site");
        }

        catchUp(traceId);
        gate.readLock().lock();
        try {
            if (!inSync || !isSequencer()) {
                throw new ProtoException(ProtoException.UNAVAILABLE,
                        "the record store is not in sync with the redo service; retry");
            }
            try (EntryLocks.Hold held = locks.lockEntries(entries)) {
                return commit(ops, owed, traceId);
            }
        } finally {
            gate.readLock().unlock();
        }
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
        List<Message> stored = new ArrayList<>(ops.size());
        long[] deletedAt = new long[ops.size()];
        long transitionTime = 0;
        for (int i = 0; i < ops.size(); i++) {
            WriteOp op = ops.get(i);
            Stored current = readRow(op.type, op.entry, op.expectedRevision != null);
            Message row = current == null ? null : current.row;
            check(op, row, i, ops.size());
            checkUnchanged(op, current, i, ops.size());
            stored.add(row);
            // Only the local sequencer stamps a transition. Neither a caller's
            // updated_at nor a retried flagged PUT can extend retention.
            // Intended: on the remote redo path (localIndex == null) nothing is
            // stamped, so nothing expires there; that path goes away with Redo.
            // applyHere refuses an entry named twice, so `current` is this
            // entry's row as it was before the whole Apply.
            if (localIndex != null && op.type.durability() != Durability.DURABILITY_MEMORY
                    && op.item != null && op.type.isDeleted(op.item)) {
                if (current != null && op.type.isDeleted(row)) {
                    deletedAt[i] = current.deletedAtMs;
                } else {
                    if (transitionTime == 0) transitionTime = clock();
                    deletedAt[i] = transitionTime;
                }
            }
        }

        boolean logged = owed != Durability.DURABILITY_MEMORY;
        // A MEMORY write is not appended, but a floor it needs raised is, at LOCAL.
        Durability appendedAt = logged ? owed : Durability.DURABILITY_LOCAL;
        boolean appended;
        long ticket;
        long seq = 0;
        long firstRevision;
        CompletableFuture<Void> acked;
        List<RedoChange> redoChanges = new ArrayList<>(ops.size());
        synchronized (order) {
            ticket = nextTicket++;
            firstRevision = nextRevision;
            nextRevision += ops.size();
            for (int i = 0; i < ops.size(); i++) {
                WriteOp op = ops.get(i);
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
                    Message old = stored.get(i);
                    map(op.type).delete(key);
                    revisions.delete(revisionKey(op.entry));
                    out.add(new ChangeFeed.Change(op.type.fullName(), key, ChangeFeed.Kind.DELETE,
                            op.type.namespaceOf(old), old.toByteArray(), revision));
                } else {
                    map(op.type).set(key, op.item);
                    revisions.set(revisionKey(op.entry), revision);
                    out.add(new ChangeFeed.Change(op.type.fullName(), key,
                            stored.get(i) == null ? ChangeFeed.Kind.ADD : ChangeFeed.Kind.MODIFY,
                            op.namespace, op.item.toByteArray(), revision));
                }
                response.addResults(Query.RecordWriteResult.newBuilder()
                        .setRevision(revision)
                        .setDurability(level));
            }
            if (appended) {
                meta.set(APPLIED_SEQ, seq);
            }
            meta.set(LAST_REVISION, firstRevision + ops.size() - 1);
            changes.publish(new ChangeFeed.Committed(out));
            return response.build();
        } catch (RuntimeException failure) {
            // A missing ack or a partial apply requires replay before a later
            // ticket can commit. Even a failed stream reset must retire this turn.
            inSync = false;
            redo.reset();
            throw failure;
        } finally {
            endTurn(ticket);
            if (interrupted || ackFailure instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
        }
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
            return new Stored(cached, revision == null ? 0L : revision, 0);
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
                    "the redo service did not ack the write at " + owed + " in time; it was not applied", e);
        }
        Status s = cause instanceof StatusRuntimeException ? ((StatusRuntimeException) cause).getStatus() : null;
        String why = s != null ? s.getCode() + ": " + s.getDescription() : String.valueOf(cause.getMessage());
        int code = ProtoException.UNAVAILABLE;
        if (s != null && s.getCode() == Status.Code.FAILED_PRECONDITION && owed == Durability.DURABILITY_REMOTE) {
            // Today's redo has no second site and refuses REMOTE outright.
            code = ProtoException.FAILED_PRECONDITION;
        }
        return new ProtoException(code, "the redo service did not ack the write at " + owed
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
        requireReadable();
        RecordType t = types.byName(type);
        if (t == null) {
            throw new ProtoException(ProtoException.INVALID_ARGUMENT, "unknown record type " + type);
        }
        EntryId id = new EntryId(type, key);
        if (localIndex != null) {
            gate.readLock().lock();
        }
        try (EntryLocks.Hold held = locks.lockEntries(List.of(id))) {
            Stored current = readRow(t, id, true);
            Message row = current == null ? null : current.row;
            if (row == null || (namespace != null && !namespace.isEmpty() && !namespace.equals(t.namespaceOf(row)))) {
                throw new ProtoException(ProtoException.NOT_FOUND, id + " not found");
            }
            // A deletion past its type's grace reads as absent, before any purge.
            if (t.hasDeletionGrace() && current.deletedAtMs > 0 && t.isDeleted(row)
                    && t.pastGrace(current.deletedAtMs, clock())) {
                throw new ProtoException(ProtoException.NOT_FOUND, id + " not found");
            }
            return current;
        } finally {
            if (localIndex != null) {
                gate.readLock().unlock();
            }
        }
    }

    /** The highest time {@link #clock} has answered. */
    private final AtomicLong clockFloor = new AtomicLong();

    // The store's time for deletion stamps and expiry (D5): max(floor, now), and
    // reading it raises the floor to that time. A clock stepped back cannot revive
    // a hidden row or shorten a new stamp's grace, and a stamp taken during a
    // forward jump holds the floor at least that high. The floor is in memory
    // only, for this store's lifetime; the journal-backed floor is later #89 work.
    private long clock() {
        long now = nowMs.getAsLong();
        if (now <= 0) {
            throw new ProtoException(ProtoException.UNAVAILABLE, "invalid store deletion clock");
        }
        return clockFloor.accumulateAndGet(now, Math::max);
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
        private transient HazelcastInstance hz;

        private SequencerCall(boolean isApply, byte[] payload, String namespace, String traceId, WriteOp.Forwarded write) {
            this.isApply = isApply;
            this.payload = payload;
            this.write = write;
            this.namespace = namespace;
            this.traceId = traceId;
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
                feed.endAll("the record store was rebuilt from the redo service; watch again");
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
        return inSync;
    }
}
