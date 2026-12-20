// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.store;

import java.io.IOException;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.hazelcast.cluster.Member;
import com.hazelcast.cluster.MembershipEvent;
import com.hazelcast.cluster.MembershipListener;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.HazelcastInstanceAware;

import io.grpc.Status;

import com.github.tacplusdev.stratum.model.chassis.diskstore.DiskStoreException;
import com.github.tacplusdev.stratum.model.chassis.diskstore.QuorumGate;
import com.github.tacplusdev.stratum.model.types.sys.errors.ProtoException;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoAppend;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoChange;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoReplayEntry;

/**
 * The tenant's log across its members (stratum#87, docs/DURABILITY.md): every
 * member journals every logged write to its own claim ({@link MemberJournal}),
 * and a write is acked once {@code minDurableCopies} (W) distinct members hold
 * it on disk. Below W the write is refused, never degraded.
 *
 * <h2>Reigns</h2>
 * The store's sequencer drives the log; each sequencer reign has an epoch. A
 * reign starts ({@link #replay}) whenever the sequencer is out of sync: at a
 * start, after any membership change, after a failed write. It promises an epoch
 * above every promise on R = N - W + 1 initialized journals (N: the tenant's
 * members), takes the best of them (highest reign, then highest seq), installs a
 * baseline folded from it on every present member and, once W have it, hands
 * that baseline to the store as one snapshot. Those that install it are in sync
 * and receive every line of the reign, in seq order. Since R + W > N, every
 * acked write is in the best journal; since 2R > N, no two reigns share an
 * epoch. The first reign (genesis) needs all N members present and no journal
 * holding a write or moved aside as damaged.
 *
 * <p>A write is acked once W members hold it, the sequencer's own journal
 * always among them.
 *
 * <p>A member joins the in-sync set only through a reign. A peer that fails an
 * append leaves it; the store keeps writing while W remain. A present member
 * outside the in-sync set is asked for its status under a backoff, off the write
 * path, and a reign that re-admits it follows only once it answers: a member that
 * hangs without leaving the cluster never holds writes up.
 *
 * <p>Readiness (stratum#102, {@link #ready}): once the store holds a reign's
 * baseline, the sequencer tells every member that installed it that the reign
 * is complete; a member is ready while its journal holds that reign's baseline
 * and every line since ({@link MemberJournal#ready}). A member that misses that
 * call is told again under a backoff, until it is told, while the reign lasts and
 * it stays in sync; no reign follows. The sequencer is ready on the same rule for
 * its own journal, and not while a reign is pending.
 */
public final class ReplicatedJournal implements RedoLog {

    private static final Logger log = LoggerFactory.getLogger(ReplicatedJournal.class);

    /** Journal calls between members. */
    public static final String EXECUTOR = "stratum.journal";
    /** Where each member's Hazelcast user context holds its {@link MemberJournal}. */
    public static final String USER_CONTEXT_KEY = "stratum.member-journal";
    /** A baseline or a read crosses in chunks of about this many bytes. */
    static final int CHUNK_BYTES = 4 << 20;
    private static final long MAX_REIGN_BACKOFF_MS = 30_000;

    private final HazelcastInstance hz;
    private final MemberJournal local;
    private final int members;
    private final int minCopies;
    private final int readQuorum;
    private final UUID membershipListener;
    private volatile long timeoutMs;

    // Guarded by this.
    private long epoch;
    /** The cluster's members (their UUIDs) when reign {@link #epoch} started, sent with each reign-complete call. */
    private Set<String> reignMembers = Set.of();
    private boolean localInSync;
    private final Map<UUID, Peer> peers = new LinkedHashMap<>();
    /** A membership change: no write before the next reign. */
    private volatile boolean mustReign = true;
    /** A present member outside the in-sync set answered: a reign can re-admit it, and follows. */
    private volatile boolean retryReign;
    private volatile long backoffMs = 1_000;
    /** Whether a status probe of the members outside the in-sync set is scheduled. */
    private final AtomicBoolean probing = new AtomicBoolean();
    /** Runs the probes and the repeated reign-complete calls, off the write path and outside this lock. */
    private final ScheduledThreadPoolExecutor retries;

    /**
     * @param members  N, the tenant's members (its seed members)
     * @param minCopies W, {@code local_journal.min_durable_copies}
     */
    public ReplicatedJournal(HazelcastInstance hz, MemberJournal local, int members, int minCopies,
                             Duration timeout) {
        requireSupported(members, minCopies);
        this.hz = hz;
        this.local = local;
        this.members = members;
        this.minCopies = minCopies;
        this.readQuorum = members - minCopies + 1;
        this.timeoutMs = timeout.toMillis();
        this.retries = new ScheduledThreadPoolExecutor(1, r -> {
            Thread t = new Thread(r, "stratum-journal-retry");
            t.setDaemon(true);
            return t;
        });
        retries.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        this.membershipListener = hz.getCluster().addMembershipListener(new MembershipListener() {
            @Override
            public void memberAdded(MembershipEvent e) {
                membershipChanged(e);
            }

            @Override
            public void memberRemoved(MembershipEvent e) {
                membershipChanged(e);
            }
        });
    }

    /**
     * Refuses a configuration this log cannot make safe: W within 1..N, and
     * 2R > N so that no two reigns can hold the same epoch.
     */
    public static void requireSupported(int members, int minCopies) {
        if (members < 1 || minCopies < 1 || minCopies > members) {
            throw new IllegalArgumentException("local_journal.min_durable_copies " + minCopies
                    + " must be between 1 and the tenant's " + members + " member(s)");
        }
        int r = members - minCopies + 1;
        if (2 * r <= members) {
            throw new IllegalArgumentException("local_journal.min_durable_copies " + minCopies + " of " + members
                    + " members is not supported: a reign needs " + r + " journals, and two reigns could then"
                    + " share an epoch; use at most " + (members + 1) / 2);
        }
    }

    private void membershipChanged(MembershipEvent e) {
        log.info("member {} {}: the journal's next write waits for a new reign", e.getMember().getAddress(),
                e.getEventType() == MembershipEvent.MEMBER_ADDED ? "joined" : "left");
        mustReign = true;
    }

    /** How long one call to a member waits. */
    public void setTimeout(Duration timeout) {
        this.timeoutMs = timeout.toMillis();
    }

    @Override
    public boolean wantsReplay() {
        return mustReign || retryReign;
    }

    @Override
    public boolean rebuildsOnReplay() {
        return true;
    }

    /** Members, this one included, that hold the reign's baseline and every line since. */
    synchronized int inSync() {
        int n = localInSync ? 1 : 0;
        for (Peer p : peers.values()) {
            if (p.inSync) {
                n++;
            }
        }
        return n;
    }

    @Override
    public void admit(RedoAppend bound) throws ProtoException {
        int copies;
        boolean own;
        synchronized (this) {
            copies = inSync();
            if (localInSync && !mustReign && readReign() == 0) {
                // The cluster's members are no longer the reign's, and the membership listener has not run yet: the
                // rows this write read may be in a partition a loss took (as reads, refused, stratum#110 review).
                mustReign = true;
            }
            own = localInSync && !mustReign;
        }
        if (!own) {
            // A member joined or left, or this member's own append failed: the next reign decides, so retry.
            throw new ProtoException(ProtoException.UNAVAILABLE, "a new reign of the journal is pending (this"
                    + " member's journal writes every line first); the write was not applied; retry");
        }
        try {
            QuorumGate.require("stratum", copies, minCopies);
        } catch (DiskStoreException refused) {
            throw new ProtoException(ProtoException.FAILED_PRECONDITION, "the write needs " + minCopies
                    + " members to hold it on disk and " + copies + " are in sync; it was not applied", refused);
        }
        int bytes;
        try {
            bytes = local.lineBytes(Long.MAX_VALUE, bound);
        } catch (IOException x) {
            throw new ProtoException(ProtoException.INTERNAL, "the write's journal line: " + x.getMessage(), x);
        }
        if (bytes > local.maxLineBytes()) {
            throw new ProtoException(ProtoException.INVALID_ARGUMENT, "the write's journal line takes up to " + bytes
                    + " bytes, over local_journal.max_line_bytes " + local.maxLineBytes() + "; it was not applied");
        }
    }

    @Override
    public synchronized CompletableFuture<Void> append(RedoAppend op) {
        if (mustReign || !localInSync) {
            // The sequencer writes its own journal first: a sequencer whose journal is not in sync starts a reign.
            return CompletableFuture.failedFuture(
                    new IllegalStateException("this member's journal is not in sync; a reign starts first"));
        }
        List<Peer> targets = new ArrayList<>();
        for (Peer p : peers.values()) {
            if (p.inSync) {
                targets.add(p);
            }
        }
        Ack ack = new Ack(minCopies, (localInSync ? 1 : 0) + targets.size());
        byte[] bytes = op.toByteArray();
        for (Peer p : targets) {
            p.send(epoch, op.getSeq(), bytes, ack);
        }
        try {
            local.append(epoch, op);
            ack.okLocal();
        } catch (IOException | RuntimeException x) {
            // Refused even if W peers hold it: its outcome is the next reign's to decide.
            localInSync = false;
            mustReign = true;
            ack.future.completeExceptionally(x);
        }
        return ack.future;
    }

    /**
     * Starts a reign (see the class comment) and hands the best journal, folded,
     * to {@code entry} once W members hold it. Called with the store's exclusive
     * gate held: no append runs.
     */
    @Override
    public synchronized void replay(String traceId, Consumer<RedoReplayEntry> entry) {
        stopPeers();
        localInSync = false;
        // Cleared before the members are read: a change after this point starts another reign.
        mustReign = false;
        retryReign = false;
        List<Member> present = new ArrayList<>(hz.getCluster().getMembers());

        // Round 1: where each journal is, to pick an epoch above every promise.
        long top = 0;
        for (Member m : present) {
            MemberJournal.Status s = call(m, JournalCall.status());
            if (s != null) {
                top = Math.max(top, Math.max(s.promised(), s.epoch()));
            }
        }
        long e = top + 1;

        // Round 2: the promise, answered with each journal's place in the same step.
        Map<Member, MemberJournal.Status> promisers = new LinkedHashMap<>();
        int initialized = 0;
        for (Member m : present) {
            MemberJournal.Status s = call(m, JournalCall.promise(e));
            if (s == null) {
                continue;
            }
            if (!s.accepted()) {
                retryLater();
                throw new IllegalStateException("member " + m.getAddress() + " has promised reign " + s.promised()
                        + ", not below " + e + ": a newer reign exists");
            }
            promisers.put(m, s);
            if (s.initialized()) {
                initialized++;
            }
        }
        // A reign carries the best journal's seq forward, so a journal at seq 0 has never held a write: with all N
        // present and none holding one, nothing can be lost, even if an earlier genesis reached only some disks.
        // A journal moved aside as damaged may have held writes: it never allows a genesis.
        boolean genesis = promisers.size() == members
                && promisers.values().stream().allMatch(s -> s.lastSeq() == 0 && !s.damaged());
        if (!genesis && initialized < readQuorum) {
            retryLater();
            throw new IllegalStateException("reign " + e + " needs " + readQuorum + " of the tenant's " + members
                    + " journals; " + initialized + " initialized journal(s) answered of " + present.size()
                    + " member(s) present (genesis needs all " + members + ", none holding a write or damaged)");
        }

        // The best journal: highest reign, then highest seq.
        Member best = null;
        MemberJournal.Status bestStatus = null;
        for (Map.Entry<Member, MemberJournal.Status> p : promisers.entrySet()) {
            MemberJournal.Status s = p.getValue();
            if (s.initialized() && (bestStatus == null || s.epoch() > bestStatus.epoch()
                    || (s.epoch() == bestStatus.epoch() && s.lastSeq() > bestStatus.lastSeq()))) {
                best = p.getKey();
                bestStatus = s;
            }
        }
        List<RedoReplayEntry> entries = best == null ? List.of() : read(best, bestStatus);
        long seq = bestStatus == null ? 0 : bestStatus.lastSeq();
        log.info("reign {}: {} initialized journal(s) of {} present, best {} at reign {} seq {}{}", e, initialized,
                present.size(), best == null ? "none" : best.getAddress(), bestStatus == null ? 0 : bestStatus.epoch(),
                seq, genesis ? " (genesis)" : "");

        // Every present promiser installs the baseline folded from it, before the store sees any of it: a line
        // the best journal holds but fewer than W members did is decided only once W members hold the baseline.
        List<RedoChange> baseline = MemberJournal.fold(entries);
        String id = UUID.randomUUID().toString();
        int accepted = 0;
        for (Member m : promisers.keySet()) {
            boolean ok;
            if (m.localMember()) {
                try {
                    local.install(e, seq, baseline);
                    ok = true;
                } catch (IOException | RuntimeException x) {
                    log.warn("reign {}: this member's journal did not install the baseline: {}", e, x.getMessage());
                    ok = false;
                }
                localInSync = ok;
            } else {
                ok = install(m, id, e, seq, baseline);
                if (ok) {
                    peers.put(m.getUuid(), new Peer(m));
                }
            }
            if (ok) {
                accepted++;
            }
        }
        if (accepted < minCopies) {
            stopPeers();
            localInSync = false;
            retryLater();
            throw new IllegalStateException("reign " + e + ": " + accepted + " member(s) installed its baseline, "
                    + minCopies + " needed; nothing of it is applied");
        }
        epoch = e;
        Set<String> ids = new HashSet<>();
        for (Member m : present) {
            ids.add(m.getUuid().toString());
        }
        reignMembers = Set.copyOf(ids);
        log.info("reign {}: {} member(s) in sync (writes need {})", e, accepted, minCopies);
        // Armed before the hand-off: a present member that did not install the baseline is probed for re-admission.
        if (accepted < present.size()) {
            retryLater();
        } else {
            backoffMs = 1_000;
        }

        // The store receives the folded state as one snapshot at seq: each row once, at its final value.
        try {
            entry.accept(RedoReplayEntry.newBuilder().setSeq(seq).setFromSnapshot(true).build());
            for (RedoChange c : baseline) {
                entry.accept(RedoReplayEntry.newBuilder().setSeq(seq).setFromSnapshot(true).addChanges(c).build());
            }
        } catch (RuntimeException x) {
            // The store does not hold this reign's state: it is not complete, and no line is acked against it.
            stopPeers();
            localInSync = false;
            mustReign = true;
            throw x;
        }

        // Complete: every member that installed the baseline is in the set writes are acked against.
        if (localInSync) {
            local.reigned(e, reignMembers);
        }
        // Peers holds only the members that installed this reign's baseline (see the install loop above).
        for (Peer p : peers.values()) {
            if (call(p.member, JournalCall.reigned(e, reignMembers)) == null) {
                // Not a reason for another reign: W members hold the baseline and writes go on. It is told again.
                log.warn("reign {}: member {} was not told the reign is complete; telling it again", e,
                        p.member.getAddress());
                tellLater(e, p, 1);
            }
        }
    }

    /**
     * Tells {@code p} again, after a backoff (1 s, doubling up to 30 s), that reign {@code e} is complete;
     * {@code tries} calls have failed so far. Until it is told, while {@code e} is the current reign and
     * {@code p} is still in sync in it: its reads wait for it.
     */
    private void tellLater(long e, Peer p, int tries) {
        try {
            retries.schedule(() -> tell(e, p, tries),
                    Math.min(1_000L << Math.min(tries - 1, 5), MAX_REIGN_BACKOFF_MS), TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException closed) {
            // This journal is closed.
        }
    }

    private void tell(long e, Peer p, int tries) {
        Set<String> members;
        synchronized (this) {
            if (epoch != e || mustReign || peers.get(p.member.getUuid()) != p || !p.inSync) {
                return;
            }
            members = reignMembers;
        }
        if (call(p.member, JournalCall.reigned(e, members)) != null) {
            log.info("reign {}: member {} told the reign is complete after {} failed call(s)", e,
                    p.member.getAddress(), tries);
            return;
        }
        tellLater(e, p, tries + 1);
    }

    /**
     * Whether this member is ready to be counted on (stratum#102): its journal
     * holds the baseline of the reign the sequencer last completed and every line
     * since; on the sequencer, also no reign pending and its own journal in sync.
     */
    public boolean ready() {
        if (!local.ready()) {
            return false;
        }
        List<Member> present = new ArrayList<>(hz.getCluster().getMembers());
        if (present.isEmpty() || !present.get(0).localMember()) {
            return true;
        }
        synchronized (this) {
            return localInSync && !mustReign;
        }
    }

    /**
     * The reign this member's reads are served under (stratum#110 review): the epoch of the completed reign whose
     * baseline this member's journal holds, while the cluster's members are still exactly those that reign
     * started with; 0 otherwise. Any change, a member lost or joined, starts a reign that may rebuild the maps,
     * and this answers 0 from the moment the member list changes, before the next reign's promise reaches this
     * member and whatever the membership listeners have run. A read takes it before and checks it after: another
     * epoch means a reign may have rebuilt the maps in between. A reign that rebuilds the maps always completes
     * under a higher epoch (each promise is above every earlier one). Takes no lock, so a reader never waits for
     * an append's force.
     */
    public long readReign() {
        MemberJournal.Reign reign = local.completed();
        Set<Member> now = hz.getCluster().getMembers();
        if (reign.members().isEmpty() || now.size() != reign.members().size()) {
            return 0;
        }
        for (Member m : now) {
            if (!reign.members().contains(m.getUuid().toString())) {
                return 0;
            }
        }
        return reign.epoch();
    }

    /** Schedules a status probe of the members outside the in-sync set ({@link #probe}), after the backoff. */
    private void retryLater() {
        if (!probing.compareAndSet(false, true)) {
            return;
        }
        long delay = backoffMs;
        backoffMs = Math.min(backoffMs * 2, MAX_REIGN_BACKOFF_MS);
        try {
            retries.schedule(this::probe, delay, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException closed) {
            probing.set(false);
        }
    }

    /**
     * Asks each present member outside the in-sync set for its status. One that answers can be re-admitted,
     * so a reign follows (the store's next write or its keeper starts it); if none answers, it asks again
     * after a longer backoff. Writes go on meanwhile. This member's own journal out of sync (its install
     * failed) needs no call: writes wait for it, so the store's next write or its keeper reigns.
     */
    private void probe() {
        probing.set(false);
        List<Member> outside = new ArrayList<>();
        long reign;
        synchronized (this) {
            if (mustReign || retryReign) {
                return;
            }
            if (!localInSync) {
                retryReign = true;
                return;
            }
            reign = epoch;
            for (Member m : hz.getCluster().getMembers()) {
                Peer p = peers.get(m.getUuid());
                if (!m.localMember() && (p == null || !p.inSync)) {
                    outside.add(m);
                }
            }
        }
        for (Member m : outside) {
            if (call(m, JournalCall.status()) != null) {
                synchronized (this) {
                    // A reign that ran meanwhile has decided it already.
                    if (epoch == reign && !mustReign) {
                        log.info("member {} answers outside the in-sync set; a reign follows to re-admit it",
                                m.getAddress());
                        retryReign = true;
                    }
                }
                return;
            }
        }
        if (!outside.isEmpty()) {
            retryLater();
        }
    }

    private List<RedoReplayEntry> read(Member m, MemberJournal.Status expected) {
        try {
            if (m.localMember()) {
                return local.entries();
            }
            List<RedoReplayEntry> out = new ArrayList<>();
            int from = 0;
            while (true) {
                JournalCall.Reply r = callOrThrow(m, JournalCall.read(expected.epoch(), expected.lastSeq(), from));
                for (byte[] b : r.entries) {
                    out.add(RedoReplayEntry.parseFrom(b));
                }
                from += r.entries.size();
                if (!r.more) {
                    return out;
                }
            }
        } catch (IOException | RuntimeException x) {
            retryLater();
            throw new IllegalStateException("reading the best journal from " + m.getAddress() + " failed: "
                    + x.getMessage(), x);
        }
    }

    private boolean install(Member m, String id, long e, long seq, List<RedoChange> baseline) {
        try {
            List<byte[]> chunk = new ArrayList<>();
            int bytes = 0;
            for (RedoChange c : baseline) {
                byte[] b = c.toByteArray();
                if (!chunk.isEmpty() && bytes + b.length > CHUNK_BYTES) {
                    callOrThrow(m, JournalCall.install(id, e, seq, chunk, false));
                    chunk = new ArrayList<>();
                    bytes = 0;
                }
                chunk.add(b);
                bytes += b.length;
            }
            callOrThrow(m, JournalCall.install(id, e, seq, chunk, true));
            return true;
        } catch (RuntimeException x) {
            log.warn("reign {}: member {} did not install the baseline: {}", e, m.getAddress(), x.getMessage());
            return false;
        }
    }

    /** {@code c} on {@code m} (this member's journal directly); null when it cannot be reached. */
    private MemberJournal.Status call(Member m, JournalCall c) {
        try {
            return callOrThrow(m, c).status;
        } catch (RuntimeException x) {
            log.warn("journal call to member {} failed: {}", m.getAddress(), x.getMessage());
            return null;
        }
    }

    private JournalCall.Reply callOrThrow(Member m, JournalCall c) {
        JournalCall.Reply r;
        if (m.localMember()) {
            r = c.on(local);
        } else {
            try {
                r = hz.getExecutorService(EXECUTOR).submitToMember(c, m).get(timeoutMs, TimeUnit.MILLISECONDS);
            } catch (InterruptedException x) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted", x);
            } catch (Exception x) {
                throw new IllegalStateException(x.getMessage(), x);
            }
        }
        if (r.error != null) {
            throw new IllegalStateException(r.error);
        }
        return r;
    }

    @Override
    public synchronized void reset() {
        // A failed write: the store replays (a new reign) before it appends again.
        mustReign = true;
    }

    private void stopPeers() {
        for (Peer p : peers.values()) {
            p.stop();
        }
        peers.clear();
    }

    @Override
    public synchronized void close() {
        try {
            hz.getCluster().removeMembershipListener(membershipListener);
        } catch (RuntimeException ignored) {
            // The member is already down.
        }
        stopPeers();
        localInSync = false;
        retries.shutdown();
    }

    /** Counts the members that hold a line on disk; the sequencer's own copy is one of them, and required. */
    private static final class Ack {
        final CompletableFuture<Void> future = new CompletableFuture<>();
        private final int needed;
        private final int targets;
        private int ok;
        private int failed;
        private boolean local;

        Ack(int needed, int targets) {
            this.needed = needed;
            this.targets = targets;
            if (targets < needed) {
                future.completeExceptionally(Status.FAILED_PRECONDITION.withDescription(
                        targets + " member(s) in sync, " + needed + " needed").asRuntimeException());
            }
        }

        /** A peer holds the line. */
        synchronized void ok() {
            ok++;
            completeIfHeld();
        }

        /** The sequencer's own journal holds the line. */
        synchronized void okLocal() {
            local = true;
            ok++;
            completeIfHeld();
        }

        private void completeIfHeld() {
            if (local && ok >= needed) {
                future.complete(null);
            }
        }

        synchronized void fail(Throwable why) {
            if (++failed > targets - needed) {
                future.completeExceptionally(why);
            }
        }
    }

    /** An in-sync peer and its ordered sender: one call at a time, in seq order. */
    private final class Peer {
        final Member member;
        final ExecutorService sender;
        volatile boolean inSync = true;

        Peer(Member member) {
            this.member = member;
            this.sender = Executors.newSingleThreadExecutor(r -> {
                Thread t = new Thread(r, "stratum-journal-" + member.getAddress());
                t.setDaemon(true);
                return t;
            });
        }

        void send(long e, long seq, byte[] op, Ack ack) {
            try {
                sender.execute(() -> {
                    if (!inSync) {
                        ack.fail(new IllegalStateException("member " + member.getAddress() + " is out of sync"));
                        return;
                    }
                    try {
                        callOrThrow(member, JournalCall.append(e, op));
                        ack.ok();
                    } catch (RuntimeException x) {
                        inSync = false;
                        log.warn("member {} did not journal seq {}: {}; it leaves the in-sync set", member.getAddress(),
                                seq, x.getMessage());
                        retryLater();
                        ack.fail(x);
                    }
                });
            } catch (RuntimeException rejected) {
                inSync = false;
                ack.fail(rejected);
            }
        }

        void stop() {
            inSync = false;
            sender.shutdownNow();
            try {
                if (!sender.awaitTermination(timeoutMs, TimeUnit.MILLISECONDS)) {
                    log.warn("the sender to member {} did not stop in {} ms", member.getAddress(), timeoutMs);
                }
            } catch (InterruptedException x) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /** One journal call to a member, run there on its {@link MemberJournal}. */
    static final class JournalCall implements Callable<JournalCall.Reply>, Serializable, HazelcastInstanceAware {
        private static final long serialVersionUID = 1L;

        enum Kind { STATUS, PROMISE, READ, INSTALL, APPEND, REIGNED }

        /** The member's answer: a status, entries, or the refusal it gave. */
        static final class Reply implements Serializable {
            private static final long serialVersionUID = 1L;
            MemberJournal.Status status;
            List<byte[]> entries = List.of();
            boolean more;
            String error;
        }

        private final Kind kind;
        private final long epoch;
        private final long seq;
        private final int from;
        private final String id;
        private final List<byte[]> payload;
        private final boolean last;
        private transient HazelcastInstance hz;

        private JournalCall(Kind kind, long epoch, long seq, int from, String id, List<byte[]> payload, boolean last) {
            this.kind = kind;
            this.epoch = epoch;
            this.seq = seq;
            this.from = from;
            this.id = id;
            this.payload = payload;
            this.last = last;
        }

        static JournalCall status() {
            return new JournalCall(Kind.STATUS, 0, 0, 0, null, List.of(), false);
        }

        static JournalCall promise(long epoch) {
            return new JournalCall(Kind.PROMISE, epoch, 0, 0, null, List.of(), false);
        }

        /** Entries from index {@code from} of the journal at reign {@code epoch}, last seq {@code seq}. */
        static JournalCall read(long epoch, long seq, int from) {
            return new JournalCall(Kind.READ, epoch, seq, from, null, List.of(), false);
        }

        static JournalCall install(String id, long epoch, long seq, List<byte[]> changes, boolean last) {
            return new JournalCall(Kind.INSTALL, epoch, seq, 0, id, changes, last);
        }

        static JournalCall append(long epoch, byte[] op) {
            return new JournalCall(Kind.APPEND, epoch, 0, 0, null, List.of(op), false);
        }

        /**
         * Reign {@code epoch}, whose cluster was {@code members} (their UUIDs), is complete; answers with the
         * member's status.
         */
        static JournalCall reigned(long epoch, Set<String> members) {
            List<byte[]> ids = new ArrayList<>(members.size());
            for (String id : members) {
                ids.add(id.getBytes(StandardCharsets.UTF_8));
            }
            return new JournalCall(Kind.REIGNED, epoch, 0, 0, null, ids, false);
        }

        @Override
        public void setHazelcastInstance(HazelcastInstance hz) {
            this.hz = hz;
        }

        @Override
        public Reply call() {
            MemberJournal j = (MemberJournal) hz.getUserContext().get(USER_CONTEXT_KEY);
            if (j == null) {
                Reply r = new Reply();
                r.error = "this member has no journal";
                return r;
            }
            return on(j);
        }

        Reply on(MemberJournal j) {
            Reply r = new Reply();
            try {
                switch (kind) {
                    case STATUS -> r.status = j.status();
                    case PROMISE -> r.status = j.promise(epoch);
                    case READ -> {
                        MemberJournal.Status s = j.status();
                        if (s.epoch() != epoch || s.lastSeq() != seq) {
                            throw new IOException("the journal moved to reign " + s.epoch() + " seq " + s.lastSeq()
                                    + " since its promise (reign " + epoch + " seq " + seq + ")");
                        }
                        List<RedoReplayEntry> all = j.entries();
                        List<byte[]> page = new ArrayList<>();
                        int bytes = 0;
                        int i = from;
                        while (i < all.size() && (page.isEmpty() || bytes < CHUNK_BYTES)) {
                            byte[] b = all.get(i++).toByteArray();
                            page.add(b);
                            bytes += b.length;
                        }
                        r.entries = page;
                        r.more = i < all.size();
                    }
                    case INSTALL -> {
                        List<RedoChange> changes = new ArrayList<>(payload.size());
                        for (byte[] b : payload) {
                            changes.add(RedoChange.parseFrom(b));
                        }
                        j.installChunk(id, epoch, seq, changes, last);
                    }
                    case APPEND -> j.append(epoch, RedoAppend.parseFrom(payload.get(0)));
                    case REIGNED -> {
                        Set<String> members = new HashSet<>();
                        for (byte[] b : payload) {
                            members.add(new String(b, StandardCharsets.UTF_8));
                        }
                        if (members.isEmpty()) {
                            // A reign always has members (the sequencer among them): one named none is not complete.
                            throw new IOException("reign " + epoch + " was completed with no members");
                        }
                        j.reigned(epoch, members);
                        r.status = j.status();
                    }
                    default -> throw new IOException("unknown journal call " + kind);
                }
            } catch (IOException | RuntimeException x) {
                r.error = x.getMessage() == null ? x.toString() : x.getMessage();
            }
            return r;
        }
    }

}
