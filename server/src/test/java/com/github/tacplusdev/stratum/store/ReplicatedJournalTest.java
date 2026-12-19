// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.store;

import static com.github.tacplusdev.stratum.store.RecordStoreTest.cert;
import static com.github.tacplusdev.stratum.store.RecordStoreTest.code;
import static com.github.tacplusdev.stratum.store.RecordStoreTest.delete;
import static com.github.tacplusdev.stratum.store.RecordStoreTest.insert;
import static com.github.tacplusdev.stratum.store.RecordStoreTest.ops;
import static com.github.tacplusdev.stratum.store.RecordStoreTest.put;
import static com.github.tacplusdev.stratum.store.RecordStoreTest.write;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;

import com.github.tacplusdev.stratum.StratumRecordTypes;
import com.github.tacplusdev.stratum.hazelcast.MemberNetwork;
import com.github.tacplusdev.stratum.hazelcast.StratumMapConfig;
import com.github.tacplusdev.stratum.model.types.services.letsencrypt.Letsencrypt.LetsEncryptCert;
import com.github.tacplusdev.stratum.model.types.sys.errors.ProtoException;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoAppend;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoChange;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoOp;
import com.github.tacplusdev.stratum.model.types.sys.spec.Spec.Durability;
import com.github.tacplusdev.stratum.model.types.vservices.query.Query;

/**
 * The tenant's journal across three members, each with its own journal
 * directory, in one JVM (stratum#87, docs/DURABILITY.md): a write is acked on
 * W = 2 of N = 3 members' disks, refused below that, and every acked write
 * survives a member's crash, a rolling restart, a full stop, and the loss of one
 * claim.
 */
class ReplicatedJournalTest {

    private static final String TENANT = "acme0001";
    private static final String TYPE = "letsencrypt.LetsEncryptCert";
    private static final int N = 3;
    private static final int W = 2;
    private static final int MAX_LINE = 1 << 20;

    @TempDir
    Path root;

    private final String cluster = "stratum-journal-" + UUID.randomUUID();
    private final List<Node> live = new ArrayList<>();

    /** One member: its journal directory, its journal, its Hazelcast member and its store. */
    private final class Node {
        final int id;
        final Path dir;
        final AtomicBoolean failAppends;
        /** How long each append on this member stalls before it runs (or fails). */
        final AtomicLong stallMs = new AtomicLong();
        /** Run once on this member's journal thread as the next baseline's tail is started (an install). */
        final java.util.concurrent.atomic.AtomicReference<Runnable> onInstall =
                new java.util.concurrent.atomic.AtomicReference<>();
        final RecordTypes types;
        final AtomicLong now;
        /** Whether the store's monotonic clock follows {@link #now} (the D5 tests drive the store's time). */
        final boolean monoIsNow;
        MemberJournal journal;
        HazelcastInstance hz;
        ReplicatedJournal log;
        RecordStore store;

        Node(int id, AtomicBoolean failAppends, RecordTypes types, AtomicLong now, boolean monoIsNow) {
            this.id = id;
            this.dir = root.resolve("member-" + id);
            this.failAppends = failAppends;
            this.types = types;
            this.now = now;
            this.monoIsNow = monoIsNow;
        }
    }

    @AfterEach
    void down() {
        for (Node n : new ArrayList<>(live)) {
            stop(n);
        }
    }

    private Node start(int id) throws IOException {
        return start(id, new AtomicBoolean(), new StratumRecordTypes(), new AtomicLong(System.currentTimeMillis()));
    }

    private Node start(int id, AtomicBoolean failAppends, RecordTypes types, AtomicLong now) throws IOException {
        return start(id, failAppends, types, now, false);
    }

    /** A member whose store's wall and monotonic clocks are both {@code now}, which the test drives. */
    private Node startClocked(int id, RecordTypes types, AtomicLong now) throws IOException {
        return start(id, new AtomicBoolean(), types, now, true);
    }

    private Node start(int id, AtomicBoolean failAppends, RecordTypes types, AtomicLong now, boolean monoIsNow)
            throws IOException {
        Node n = new Node(id, failAppends, types, now, monoIsNow);
        Files.createDirectories(n.dir);
        n.journal = MemberJournal.open(n.dir, TENANT, MAX_LINE, (dir, tail) -> {
            // An install starts a new tail (an append adds to the existing one).
            Runnable installing = Files.exists(dir.resolve(tail)) ? null : n.onInstall.getAndSet(null);
            if (installing != null) {
                installing.run();
            }
            long stall = n.stallMs.get();
            if (stall > 0) {
                try {
                    Thread.sleep(stall);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            if (failAppends.get()) {
                throw new UncheckedIOException(new IOException("injected disk failure"));
            }
        });
        Config cfg = StratumMapConfig.build(TENANT, MemberNetwork.alone(new InetSocketAddress("127.0.0.1", 5701)), 1,
                null);
        cfg.setClusterName(cluster);
        cfg.getNetworkConfig().getMemberAddressProviderConfig().setEnabled(false);
        cfg.getNetworkConfig().setPort(5901).setPortAutoIncrement(true);
        cfg.getNetworkConfig().getJoin().getTcpIpConfig().addMember("127.0.0.1");
        cfg.getUserContext().put(ReplicatedJournal.USER_CONTEXT_KEY, n.journal);
        n.hz = Hazelcast.newHazelcastInstance(cfg);
        n.log = new ReplicatedJournal(n.hz, n.journal, N, W, Duration.ofSeconds(5));
        n.store = monoIsNow
                ? new RecordStore(n.hz, types, n.log, Duration.ofSeconds(5), new EntryLocks(), t -> { }, now::get,
                        now::get, RecordStore.DEFAULT_CLOCK_MAX_FORWARD, RecordStore.DEFAULT_CLOCK_CATCH_UP_PERCENT)
                : new RecordStore(n.hz, types, n.log, Duration.ofSeconds(5), new EntryLocks(), t -> { }, now::get);
        live.add(n);
        return n;
    }

    private Node restart(Node old) throws IOException {
        return start(old.id, old.failAppends, old.types, old.now, old.monoIsNow);
    }

    /** A graceful stop: the member leaves and releases its journal. */
    private void stop(Node n) {
        live.remove(n);
        try {
            n.store.shutdown();
        } finally {
            try {
                n.hz.shutdown();
            } finally {
                n.journal.close();
            }
        }
    }

    /** A crash: the member vanishes without leaving, and its process lock goes with it. */
    private void kill(Node n) {
        live.remove(n);
        n.hz.getLifecycleService().terminate();
        try {
            n.store.shutdown();
        } finally {
            n.journal.close();
        }
    }

    /** Waits for the sequencer of {@code members} live members to hold a reign with {@code inSync} in sync. */
    private Node settle(int members, int inSync) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 60_000;
        String last = "";
        while (System.currentTimeMillis() < deadline) {
            for (Node n : live) {
                if (n.hz.getCluster().getMembers().size() == members && n.store.isSequencer()) {
                    try {
                        n.store.catchUp();
                        if (n.store.inSync() && n.log.inSync() == inSync) {
                            return n;
                        }
                        last = n.log.inSync() + " in sync";
                    } catch (ProtoException e) {
                        last = e.getMessage();
                    }
                }
            }
            Thread.sleep(100);
        }
        throw new AssertionError("no reign with " + inSync + " of " + members + " in sync: " + last);
    }

    private Node settle() throws InterruptedException {
        return settle(live.size(), live.size());
    }

    /** A write that retries while a reign is under way (UNAVAILABLE), as a client would. */
    private static long retrying(RecordStore s, Query.RecordOp op)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + 30_000;
        while (true) {
            try {
                return write(s, op);
            } catch (ProtoException e) {
                if (e.getCode() != ProtoException.UNAVAILABLE || System.currentTimeMillis() > deadline) {
                    throw e;
                }
                Thread.sleep(50);
            }
        }
    }

    /** Each row's revision in the maps, read on {@code n}. */
    private static Map<String, Long> mapRows(Node n) {
        Map<String, Long> out = new LinkedHashMap<>();
        for (String key : n.hz.<String, LetsEncryptCert>getMap(TYPE).keySet()) {
            out.put(key, n.store.revision(TYPE, StratumRecordTypes.letsEncryptCertKey(key)));
        }
        return out;
    }

    /** Each row's revision in {@code n}'s own journal. */
    private static Map<String, Long> journalRows(Node n) throws IOException {
        Map<String, Long> out = new LinkedHashMap<>();
        for (RedoChange c : MemberJournal.fold(n.journal.entries())) {
            if (c.getRecordType().equals(TYPE)) {
                out.put(EntryId.mapKey(c.getKey()), c.getRevision());
            }
        }
        return out;
    }

    private void assertEverywhere(Map<String, Long> acked) throws IOException {
        for (Node n : live) {
            Map<String, Long> journal = journalRows(n);
            Map<String, Long> maps = mapRows(n);
            for (Map.Entry<String, Long> a : acked.entrySet()) {
                assertEquals(a.getValue(), journal.get(a.getKey()), "member " + n.id + "'s journal, row " + a.getKey());
                assertEquals(a.getValue(), maps.get(a.getKey()), "the maps on member " + n.id + ", row " + a.getKey());
            }
        }
    }

    private List<Node> startAll() throws Exception {
        List<Node> nodes = new ArrayList<>();
        for (int i = 0; i < N; i++) {
            nodes.add(start(i));
        }
        settle();
        return nodes;
    }

    // -----------------------------------------------------------------------
    // Acks
    // -----------------------------------------------------------------------

    @Test
    @Timeout(180)
    void aWriteIsOnEveryMembersDiskAndAckedOnTwo() throws Exception {
        List<Node> nodes = startAll();
        long rev = write(nodes.get(1).store, put(cert("a", 1)));
        // A multi-row Apply from another member is one line on every journal.
        var both = nodes.get(2).store.apply(ops(insert(cert("b", 2)), insert(cert("c", 3))));
        assertEverywhere(Map.of("a", rev, "b", both.getResults(0).getRevision(),
                "c", both.getResults(1).getRevision()));
        for (Node n : nodes) {
            List<com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoReplayEntry> tail =
                    n.journal.entries().stream().filter(e -> !e.getFromSnapshot()).toList();
            assertEquals(2, tail.size(), "member " + n.id + " holds one line per Apply");
            assertEquals(2, tail.get(1).getChangesCount());
        }
    }

    @Test
    @Timeout(180)
    void aWriteIsRefusedWhenOnlyOneMemberIsDurable() throws Exception {
        // Two members' disks fail from the start: genesis reaches only the sequencer, so no reign holds.
        AtomicBoolean broken = new AtomicBoolean(true);
        Node a = start(0);
        start(1, broken, new StratumRecordTypes(), new AtomicLong(1000));
        start(2, broken, new StratumRecordTypes(), new AtomicLong(1000));
        waitFor(() -> a.hz.getCluster().getMembers().size() == N);
        assertEquals(ProtoException.UNAVAILABLE, code(a.store::catchUp));
        assertEquals(ProtoException.UNAVAILABLE, code(() -> write(a.store, put(cert("a", 1)))));
        assertNull(a.hz.getMap(TYPE).get("a"), "nothing applied");
        assertTrue(journalRows(a).isEmpty(), "nothing journalled");

        // The disks recover: the next reign admits them and writes are acked.
        broken.set(false);
        Node again = settle(N, N);
        long rev = retrying(again.store, put(cert("a", 1)));
        assertEverywhere(Map.of("a", rev));

        // Two members in sync stop journalling: their failures refuse the write (W = 2 needs one of them).
        broken.set(true);
        assertEquals(ProtoException.UNAVAILABLE, code(() -> write(again.store, put(cert("b", 2)))));
        assertNull(again.hz.getMap(TYPE).get("b"), "a write W members did not hold is not applied");
        // The failed write starts a reign, which cannot hold W members: the next write is refused before it
        // takes a seq.
        long before = again.store.nextSeq();
        assertEquals(ProtoException.UNAVAILABLE, code(() -> write(again.store, put(cert("c", 3)))));
        assertEquals(before, again.store.nextSeq(), "a refused write takes no seq");
        assertNull(again.hz.getMap(TYPE).get("c"));
        assertFalse(journalRows(again).containsKey("c"), "nothing journalled");
    }

    @Test
    @Timeout(180)
    void aWriteTheSequencersOwnDiskRefusesIsNotAckedThoughBothPeersHoldIt() throws Exception {
        startAll();
        Node seq = live.stream().filter(n -> n.store.isSequencer()).findFirst().orElseThrow();
        // The sequencer's disk is slow, then fails: both peers hold the line well before.
        seq.stallMs.set(1_000);
        seq.failAppends.set(true);
        assertEquals(ProtoException.UNAVAILABLE, code(() -> write(seq.store, put(cert("a", 1)))));
        assertNull(seq.hz.getMap(TYPE).get("a"), "not applied without the sequencer's own copy");
        assertFalse(seq.log.ready(), "a sequencer whose own disk failed a line is not ready (stratum#102)");
        seq.stallMs.set(0);
        seq.failAppends.set(false);
        Node again = settle();
        long b = retrying(again.store, put(cert("b", 2)));
        assertEverywhere(Map.of("b", b));
    }

    @Test
    @Timeout(180)
    void aLineOnOneDiskReachesMemoryOnlyOnceWMembersHoldIt() throws Exception {
        List<Node> nodes = startAll();
        Node a = nodes.get(0);
        assertTrue(a.store.isSequencer());
        Node b = nodes.get(1);
        // Both peers fail: the line is on the sequencer's disk only, and the write is not acked.
        b.failAppends.set(true);
        nodes.get(2).failAppends.set(true);
        assertEquals(ProtoException.UNAVAILABLE, code(() -> write(a.store, put(cert("l", 1)))));
        stop(nodes.get(2));
        // A reign of the sequencer and a member whose disk still fails: one member holds its baseline.
        assertEquals(ProtoException.UNAVAILABLE, code(a.store::catchUp));
        for (Node n : live) {
            assertNull(n.hz.getMap(TYPE).get("l"), "member " + n.id + " serves a line only one disk holds");
        }
        // The disk recovers: the line is decided with W members holding it.
        b.failAppends.set(false);
        settle(2, 2);
        for (Node n : live) {
            assertTrue(n.hz.getMap(TYPE).containsKey("l"), "member " + n.id);
            assertTrue(journalRows(n).containsKey("l"), "member " + n.id + "'s journal");
        }
    }

    @Test
    @Timeout(180)
    void aWriteOverMaxLineBytesIsRefusedBeforeItTakesASeq() throws Exception {
        List<Node> nodes = startAll();
        RecordStore s = nodes.get(0).store;
        var huge = cert("big", 1).toBuilder().addHostnames("x".repeat(MAX_LINE)).build();
        long before = s.nextSeq();
        assertEquals(ProtoException.INVALID_ARGUMENT, code(() -> write(s, put(huge))));
        assertEquals(before, s.nextSeq());
        for (Node n : live) {
            assertFalse(journalRows(n).containsKey("big"));
        }
        assertTrue(write(s, put(cert("small", 1))) > 0, "the store stays in sync");
    }

    // -----------------------------------------------------------------------
    // Restarts
    // -----------------------------------------------------------------------

    @Test
    @Timeout(300)
    void killTheSequencerMidStreamAndRestartIt() throws Exception {
        List<Node> nodes = startAll();
        Node first = nodes.get(0);
        Node writer = nodes.get(1);
        Map<String, Long> acked = new ConcurrentHashMap<>();
        AtomicBoolean stopWriting = new AtomicBoolean();
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            Future<?> writes = pool.submit(() -> {
                for (int i = 0; !stopWriting.get(); i++) {
                    String id = "k" + i;
                    acked.put(id, retrying(writer.store, put(cert(id, i + 1))));
                }
                return null;
            });
            waitForWrites(writes, () -> acked.size() >= 10);
            kill(first);
            int atKill = acked.size();
            waitForWrites(writes, () -> acked.size() >= atKill + 10);
            Node back = restart(first);
            int atRestart = acked.size();
            waitForWrites(writes, () -> acked.size() >= atRestart + 10);
            stopWriting.set(true);
            writes.get(60, TimeUnit.SECONDS);
            nodes.set(0, back);
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(30, TimeUnit.SECONDS));
        }
        settle();
        assertEverywhere(acked);

        // A full stop afterwards still holds every acked write.
        for (Node n : new ArrayList<>(live)) {
            stop(n);
        }
        for (Node n : nodes) {
            restart(n);
        }
        settle();
        assertEverywhere(acked);
    }

    @Test
    @Timeout(300)
    void rollingRestartOfAllThreeKeepsWriting() throws Exception {
        List<Node> nodes = startAll();
        Map<String, Long> acked = new LinkedHashMap<>();
        acked.put("before", write(nodes.get(0).store, put(cert("before", 1))));
        for (int i = N - 1; i >= 0; i--) {
            Node going = nodes.get(i);
            stop(going);
            // Two members remain: W = 2 is met and writes go on.
            Node other = live.get(0);
            acked.put("while-" + i, retrying(other.store, put(cert("while-" + i, i + 10))));
            nodes.set(i, restart(going));
            settle();
            acked.put("after-" + i, retrying(nodes.get(i).store, put(cert("after-" + i, i + 20))));
        }
        assertEverywhere(acked);
    }

    @Test
    @Timeout(240)
    void fullStopAndRestartKeepsRowsDeletesRevisionsAndApplies() throws Exception {
        List<Node> nodes = startAll();
        RecordStore s = nodes.get(0).store;
        long a = write(s, put(cert("a", 1)));
        write(s, put(cert("gone", 2)));
        write(s, delete("gone"));
        var both = s.apply(ops(insert(cert("b", 3)), insert(cert("c", 4))));
        Map<String, Long> acked = Map.of("a", a, "b", both.getResults(0).getRevision(),
                "c", both.getResults(1).getRevision());
        long highest = both.getResults(1).getRevision();
        for (Node n : new ArrayList<>(live)) {
            stop(n);
        }
        for (Node n : nodes) {
            restart(n);
        }
        Node seq = settle();
        assertEverywhere(acked);
        for (Node n : live) {
            assertNull(n.hz.getMap(TYPE).get("gone"), "a delete survives the restart");
            assertFalse(journalRows(n).containsKey("gone"));
        }
        assertTrue(write(seq.store, put(cert("d", 5))) > highest, "revisions continue above every one handed out");
    }

    @Test
    @Timeout(240)
    void twoMembersCrashAndTheMapsAreRebuiltFromTheJournal() throws Exception {
        List<Node> nodes = startAll();
        Map<String, Long> acked = new LinkedHashMap<>();
        for (int i = 0; i < 40; i++) {
            acked.put("r" + i, write(nodes.get(0).store, put(cert("r" + i, i + 1))));
        }
        // With one backup, partitions held only by the two lost members leave the maps.
        kill(nodes.get(1));
        kill(nodes.get(2));
        // One journal is not a read quorum: the survivor serves no write.
        assertEquals(ProtoException.UNAVAILABLE, code(() -> write(nodes.get(0).store, put(cert("x", 1)))));
        nodes.set(1, restart(nodes.get(1)));
        nodes.set(2, restart(nodes.get(2)));
        settle();
        assertEverywhere(acked);
    }

    @Test
    @Timeout(240)
    void aReignRemovesRowsTheJournalDoesNotHoldEvenWhenTheStoresPlaceWasLost() throws Exception {
        List<Node> nodes = startAll();
        Node seq = live.stream().filter(n -> n.store.isSequencer()).findFirst().orElseThrow();
        long a = write(seq.store, put(cert("a", 1)));
        // As after two members crash at once: a row the journal does not hold (a delete W members have but
        // nobody applied) survives in the maps, and the partition holding the store's place is gone. The next
        // sequencer has never replayed itself.
        seq.hz.getMap(TYPE).set("ghost", cert("ghost", 2));
        seq.hz.getMap(RecordStore.META_MAP).clear();
        stop(seq);
        settle();
        for (Node n : live) {
            assertNull(n.hz.getMap(TYPE).get("ghost"), "member " + n.id + " still serves a row the journal lacks");
        }
        assertEverywhere(Map.of("a", a));
    }

    // -----------------------------------------------------------------------
    // Claims
    // -----------------------------------------------------------------------

    @Test
    @Timeout(300)
    void anAckedWriteSurvivesLosingOneOfTheTwoClaimsThatHeldIt() throws Exception {
        List<Node> nodes = startAll();
        Map<String, Long> acked = new LinkedHashMap<>();
        acked.put("a", write(nodes.get(0).store, put(cert("a", 1))));
        // While member 2 is away, a new reign holds members 0 and 1, and a write lands on them only: member 2's
        // journal is of an older reign.
        stop(nodes.get(2));
        settle(2, 2);
        acked.put("x", retrying(nodes.get(0).store, put(cert("x", 2))));
        assertTrue(nodes.get(1).journal.status().epoch() > nodes.get(2).journal.status().epoch());
        for (Node n : new ArrayList<>(live)) {
            stop(n);
        }
        // Member 0's claim is lost; member 2, which never saw x, starts first (it is the sequencer).
        deleteTree(nodes.get(0).dir);
        Node stale = restart(nodes.get(2));
        Node fresh = restart(nodes.get(0));
        Node held = restart(nodes.get(1));
        Node seq = settle();
        assertEquals(stale, seq);
        assertEverywhere(acked);
        assertTrue(journalRows(fresh).containsKey("x"), "the new claim was re-based");
        assertTrue(journalRows(held).containsKey("x"));
    }

    @Test
    @Timeout(240)
    void aRecreatedClaimDoesNotCountTowardTheReadQuorum() throws Exception {
        List<Node> nodes = startAll();
        write(nodes.get(0).store, put(cert("a", 1)));
        stop(nodes.get(2));
        stop(nodes.get(1));
        // The survivor and a recreated (empty) claim: one initialized journal, not two.
        deleteTree(nodes.get(2).dir);
        Node empty = restart(nodes.get(2));
        Thread.sleep(2_000);
        assertEquals(ProtoException.UNAVAILABLE, code(() -> write(nodes.get(0).store, put(cert("b", 2)))));
        assertNull(nodes.get(0).hz.getMap(TYPE).get("b"));
        assertTrue(journalRows(empty).isEmpty());
        // The second intact claim returns: the reign holds, and the recreated claim is re-based.
        restart(nodes.get(1));
        Node seq = settle();
        long b = retrying(seq.store, put(cert("b", 2)));
        assertEquals(b, journalRows(empty).get("b"));
    }

    @Test
    @Timeout(240)
    void aTenantThatNeverWroteStartsAgainWhenOnlyOneJournalReachedGenesis() throws Exception {
        List<Node> nodes = startAll();
        for (Node n : new ArrayList<>(live)) {
            stop(n);
        }
        // As if genesis had reached only member 0's disk: one initialized journal, no write anywhere.
        deleteTree(nodes.get(1).dir);
        deleteTree(nodes.get(2).dir);
        for (Node n : nodes) {
            restart(n);
        }
        Node seq = settle();
        long a = retrying(seq.store, put(cert("a", 1)));
        assertEverywhere(Map.of("a", a));
    }

    @Test
    @Timeout(240)
    void whenEveryJournalIsDamagedTheTenantDoesNotStartEmpty() throws Exception {
        List<Node> nodes = startAll();
        write(nodes.get(0).store, put(cert("a", 1)));
        for (Node n : new ArrayList<>(live)) {
            stop(n);
        }
        for (Node n : nodes) {
            damage(tailOf(n.dir));
        }
        List<Node> back = new ArrayList<>();
        for (Node n : nodes) {
            back.add(restart(n));
        }
        Node seq = back.get(0);
        waitFor(() -> seq.hz.getCluster().getMembers().size() == N);
        assertEquals(ProtoException.UNAVAILABLE, code(seq.store::catchUp), "no genesis over damaged journals");
        assertEquals(ProtoException.UNAVAILABLE, code(() -> write(seq.store, put(cert("b", 2)))));
        for (Node n : back) {
            assertFalse(n.journal.status().initialized(), "member " + n.id);
            assertTrue(n.journal.status().damaged(), "member " + n.id);
        }
    }

    @Test
    @Timeout(240)
    void aDamagedJournalIsMovedAsideAndRebased() throws Exception {
        List<Node> nodes = startAll();
        long a = write(nodes.get(0).store, put(cert("a", 1)));
        long b = write(nodes.get(0).store, put(cert("b", 2)));
        for (Node n : new ArrayList<>(live)) {
            stop(n);
        }
        // Flip a digit in a middle line of member 2's tail: its checksum no longer matches.
        damage(tailOf(nodes.get(2).dir));
        for (Node n : nodes) {
            restart(n);
        }
        settle();
        assertEverywhere(Map.of("a", a, "b", b));
        try (Stream<Path> files = Files.list(nodes.get(2).dir)) {
            assertTrue(files.anyMatch(p -> p.getFileName().toString().contains(".damaged-")), "kept for inspection");
        }
    }

    // -----------------------------------------------------------------------
    // Open: torn and unacknowledged last lines, the tenant stamp
    // -----------------------------------------------------------------------

    @Test
    @Timeout(240)
    void anInterruptedAndAnUnacknowledgedLastLineAreRecoveredAtOpen() throws Exception {
        List<Node> nodes = startAll();
        long a = write(nodes.get(0).store, put(cert("a", 1)));
        for (Node n : new ArrayList<>(live)) {
            stop(n);
        }
        // Member 0 holds one more complete line, which no other member has: never acked.
        long last;
        long epoch;
        try (MemberJournal j = MemberJournal.open(nodes.get(0).dir, TENANT, MAX_LINE)) {
            last = j.status().lastSeq();
            epoch = j.status().epoch();
            j.append(epoch, RedoAppend.newBuilder().setSeq(last + 1).setDurability(Durability.DURABILITY_LOCAL)
                    .addChanges(RedoChange.newBuilder().setRecordType(TYPE)
                            .setKey(StratumRecordTypes.letsEncryptCertKey("u")).setOp(RedoOp.REDO_OP_PUT)
                            .setValue(cert("u", 7).toByteString()).setRevision(1_000_000)).build());
        }
        // Member 1 crashed mid-append: an unterminated fragment ends its tail.
        Files.write(tailOf(nodes.get(1).dir), "{\"epoch\":".getBytes(StandardCharsets.UTF_8),
                StandardOpenOption.APPEND);
        try (MemberJournal j = MemberJournal.open(nodes.get(1).dir, TENANT, MAX_LINE)) {
            assertTrue(j.status().initialized(), "a torn tail does not fail the open");
            assertEquals(last, j.status().lastSeq());
        }
        for (Node n : nodes) {
            restart(n);
        }
        settle();
        // The unacknowledged line was durable on one member: its outcome is the reign's, and it is applied.
        assertEverywhere(Map.of("a", a, "u", 1_000_000L));
    }

    @Test
    void aVolumeOfAnotherTenantIsRefused() throws Exception {
        Path dir = Files.createDirectories(root.resolve("claim"));
        MemberJournal.open(dir, TENANT, MAX_LINE).close();
        IOException refused = assertThrows(IOException.class, () -> MemberJournal.open(dir, "other002", MAX_LINE));
        assertTrue(refused.getMessage().contains("belongs to tenant " + TENANT), refused.getMessage());

        // A journal without a stamp is refused too: it could be anyone's.
        Path unstamped = Files.createDirectories(root.resolve("unstamped"));
        Files.writeString(unstamped.resolve(MemberJournal.BASELINE), "{}");
        IOException none = assertThrows(IOException.class, () -> MemberJournal.open(unstamped, TENANT, MAX_LINE));
        assertTrue(none.getMessage().contains("names no tenant"), none.getMessage());
    }

    @Test
    void aJournalRefusesLinesAndBaselinesBelowItsPromise() throws Exception {
        Path dir = Files.createDirectories(root.resolve("promise"));
        try (MemberJournal j = MemberJournal.open(dir, TENANT, MAX_LINE)) {
            assertTrue(j.promise(1).accepted());
            j.install(1, 0, List.of());
            RedoAppend line = RedoAppend.newBuilder().setSeq(1).setDurability(Durability.DURABILITY_LOCAL)
                    .addChanges(RedoChange.newBuilder().setRecordType(TYPE)
                            .setKey(StratumRecordTypes.letsEncryptCertKey("a")).setOp(RedoOp.REDO_OP_PUT)
                            .setValue(cert("a", 1).toByteString()).setRevision(1)).build();
            j.append(1, line);
            // A newer reign's promise, answered with the place it froze.
            MemberJournal.Status s = j.promise(2);
            assertTrue(s.accepted());
            assertEquals(1, s.lastSeq());
            assertFalse(j.promise(2).accepted(), "a promise only moves up");
            // The old reign can append no more, and cannot install below the promise.
            assertThrows(IOException.class, () -> j.append(1, line.toBuilder().setSeq(2).build()));
            assertThrows(IOException.class, () -> j.install(1, 1, List.of()));
            assertEquals(1, j.status().lastSeq());
        }
        // The promise is durable.
        try (MemberJournal j = MemberJournal.open(dir, TENANT, MAX_LINE)) {
            assertEquals(2, j.status().promised());
        }
    }

    @Test
    void unsupportedFloorsAreRefused() {
        ReplicatedJournal.requireSupported(3, 2);
        ReplicatedJournal.requireSupported(3, 1);
        ReplicatedJournal.requireSupported(1, 1);
        assertThrows(IllegalArgumentException.class, () -> ReplicatedJournal.requireSupported(3, 3));
        assertThrows(IllegalArgumentException.class, () -> ReplicatedJournal.requireSupported(3, 4));
        assertThrows(IllegalArgumentException.class, () -> ReplicatedJournal.requireSupported(3, 0));
    }

    // -----------------------------------------------------------------------
    // Readiness: stratum.Reign (stratum#102)
    // -----------------------------------------------------------------------

    private Node sequencer() {
        return live.stream().filter(n -> n.store.isSequencer()).findFirst().orElseThrow();
    }

    @Test
    @Timeout(180)
    void everyMemberIsNotReadyUntilTheFirstReignCompletes() throws Exception {
        List<Node> nodes = new ArrayList<>();
        for (int i = 0; i < N; i++) {
            nodes.add(start(i));
        }
        waitFor(() -> nodes.get(0).hz.getCluster().getMembers().size() == N);
        for (Node n : nodes) {
            assertFalse(n.log.ready(), "member " + n.id + " before any reign");
        }
        settle();
        for (Node n : nodes) {
            assertTrue(n.log.ready(), "member " + n.id + " once the first reign is complete");
        }
    }

    @Test
    @Timeout(300)
    void aMemberRestartedMidStreamIsNotReadyUntilTheNextReignRebasesIt() throws Exception {
        startAll();
        Node seq = sequencer();
        Node peer = live.stream().filter(n -> n != seq).findFirst().orElseThrow();
        write(seq.store, put(cert("a", 1)));
        kill(peer);
        waitFor(() -> !seq.log.ready());
        // Writes go on with the other two after a reign.
        long b = retrying(seq.store, put(cert("b", 2)));
        assertTrue(seq.log.ready(), "the sequencer, in sync with a completed reign of two");
        Node back = restart(peer);
        waitFor(() -> back.hz.getCluster().getMembers().size() == N);
        assertFalse(back.log.ready(), "a restarted member holds an older reign's journal until a reign re-bases it");
        waitFor(() -> !seq.log.ready());
        assertFalse(seq.log.ready(), "the sequencer, while the reign the member's return starts is pending");
        settle();
        for (Node n : live) {
            assertTrue(n.log.ready(), "member " + n.id + " after the reign that re-based the restarted member");
        }
        assertEquals(b, journalRows(back).get("b"));
    }

    @Test
    @Timeout(300)
    void aMemberWhoseDiskRefusesIsNotReady() throws Exception {
        startAll();
        Node seq = sequencer();
        Node peer = live.stream().filter(n -> n != seq).findFirst().orElseThrow();
        for (Node n : live) {
            assertTrue(n.log.ready(), "member " + n.id);
        }
        peer.failAppends.set(true);
        write(seq.store, put(cert("a", 1)));
        waitFor(() -> !peer.log.ready());
        // The next reign's first call reads the journal again; a failed line keeps it out until a reign re-bases it.
        peer.journal.status();
        assertFalse(peer.log.ready(), "a member whose disk refused a line");
        assertTrue(seq.log.ready(), "the sequencer and the other member are still in sync");
        peer.failAppends.set(false);
        settle(N, N);
        assertTrue(peer.log.ready(), "re-based by the next reign");
    }

    /**
     * Holds {@code n}'s journal, so every journal call on it waits, as on a member that hangs but stays in the
     * cluster; returns once it is held. {@code release} lets it go.
     */
    private static Thread hang(Node n, java.util.concurrent.CountDownLatch held,
                               java.util.concurrent.CountDownLatch release) {
        Thread t = new Thread(() -> {
            synchronized (n.journal) {
                held.countDown();
                try {
                    release.await(120, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }, "hung-member-" + n.id);
        t.setDaemon(true);
        t.start();
        return t;
    }

    /**
     * A member that installed a reign's baseline but missed the call saying the reign is complete is told
     * again, under a backoff; no new reign follows and the store stays in sync meanwhile.
     */
    @Test
    @Timeout(180)
    void aMemberThatMissesTheReignCompleteCallIsToldAgainWithoutAnotherReign() throws Exception {
        startAll();
        Node seq = sequencer();
        Node late = live.stream().filter(n -> n != seq).findFirst().orElseThrow();
        // Once it has installed the next baseline, the member's journal calls fail ("this member has no
        // journal"): the reign's call that completes it fails, and so do the first calls after it.
        late.onInstall.set(() -> late.hz.getUserContext().remove(ReplicatedJournal.USER_CONTEXT_KEY));
        long before = seq.journal.status().epoch();
        seq.log.reset();
        assertEquals(seq, settle());
        long e = seq.journal.status().epoch();
        assertTrue(e > before, "a new reign");
        assertFalse(late.log.ready(), "not told the reign is complete");
        Thread.sleep(3_000);
        assertTrue(seq.store.inSync(), "a missed reign-complete call starts no reign");
        assertFalse(late.log.ready());
        late.hz.getUserContext().put(ReplicatedJournal.USER_CONTEXT_KEY, late.journal);
        waitFor(late.log::ready);
        assertEquals(e, seq.journal.status().epoch(), "told again, in the same reign");
        assertEquals(e, late.journal.status().epoch());
        assertTrue(seq.store.inSync());
        for (Node n : live) {
            assertTrue(n.log.ready(), "member " + n.id);
        }
    }

    /**
     * A member that hangs but is not evicted leaves the other two serving: every write is acked on W = 2 with
     * no reign while it cannot be re-admitted, and the sequencer and the other member stay ready. Once it
     * answers, a reign re-admits it.
     */
    @Test
    @Timeout(240)
    void aHungThirdMemberLeavesTheOtherTwoServing() throws Exception {
        startAll();
        Node seq = sequencer();
        List<Node> peers = live.stream().filter(n -> n != seq).toList();
        Node hung = peers.get(0);
        Node other = peers.get(1);
        seq.log.setTimeout(Duration.ofSeconds(1));
        long e = seq.journal.status().epoch();
        var held = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        Map<String, Long> acked = new LinkedHashMap<>();
        try {
            hang(hung, held, release);
            assertTrue(held.await(10, TimeUnit.SECONDS));
            long until = System.currentTimeMillis() + 10_000;
            for (int i = 0; System.currentTimeMillis() < until; i++) {
                acked.put("w" + i, write(seq.store, put(cert("w" + i, i))));
                assertTrue(seq.log.ready(), "the sequencer, write " + i);
                assertTrue(other.log.ready(), "the other member, write " + i);
                Thread.sleep(200);
            }
            assertEquals(e, seq.journal.status().epoch(), "no reign while the hung member cannot be re-admitted");
        } finally {
            release.countDown();
        }
        settle(N, N);
        for (Node n : live) {
            assertTrue(n.log.ready(), "member " + n.id + " once the hung member is re-admitted");
        }
        assertEverywhere(acked);
    }

    /**
     * A reign in which W peers installed the baseline but the sequencer's own journal did not leaves writes
     * refused (the sequencer writes its own journal first), so another reign follows under the backoff.
     */
    @Test
    @Timeout(180)
    void aReignTheSequencersOwnJournalMissedIsFollowedByAnother() throws Exception {
        startAll();
        Node seq = sequencer();
        long before = seq.journal.status().epoch();
        seq.onInstall.set(() -> {
            throw new UncheckedIOException(new IOException("injected: the sequencer's disk refuses the baseline"));
        });
        seq.log.reset();
        seq.store.catchUp();
        assertEquals(N - 1, seq.log.inSync(), "both peers hold the reign's baseline, the sequencer does not");
        long rev = retrying(seq.store, put(cert("a", 1)));
        assertTrue(seq.journal.status().epoch() > before + 1, "a second reign re-based the sequencer's journal");
        assertTrue(seq.log.ready());
        assertEverywhere(Map.of("a", rev));
    }

    /** A reign whose snapshot the store did not take is not complete: the next write waits for another reign. */
    @Test
    @Timeout(180)
    void aReignWhoseHandOffFailsIsNotTakenAsComplete() throws Exception {
        startAll();
        Node seq = settle();
        long last = seq.journal.status().lastSeq();
        assertThrows(IllegalStateException.class, () -> seq.log.replay("", entry -> {
            throw new IllegalStateException("injected: the store refused the snapshot");
        }));
        assertTrue(seq.log.wantsReplay(), "a reign follows");
        assertFalse(seq.log.ready(), "the sequencer, with no reign complete");
        CompletableFuture<Void> refused = seq.log.append(RedoAppend.newBuilder().setSeq(last + 1)
                .setDurability(Durability.DURABILITY_LOCAL).build());
        assertTrue(refused.isCompletedExceptionally(), "no line is acked against the failed reign");
        Node again = settle();
        long rev = retrying(again.store, put(cert("a", 1)));
        assertEverywhere(Map.of("a", rev));
    }

    // -----------------------------------------------------------------------
    // Journal I/O is never interrupted (tacplus-dev/tacplus#1295)
    // -----------------------------------------------------------------------

    @Test
    @Timeout(60)
    void anInterruptedCallerNeverReachesTheJournalsFiles() throws Exception {
        Path dir = Files.createDirectories(root.resolve("interrupted"));
        AtomicBoolean pause = new AtomicBoolean();
        java.util.concurrent.CountDownLatch entered = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
        try (MemberJournal j = MemberJournal.open(dir, TENANT, MAX_LINE, (d, tail) -> {
            if (pause.getAndSet(false)) {
                entered.countDown();
                // A slow disk: an interrupt meanwhile stays set for the write that follows.
                boolean interrupted = false;
                while (true) {
                    try {
                        release.await();
                        break;
                    } catch (InterruptedException e) {
                        interrupted = true;
                    }
                }
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        })) {
            j.install(1, 0, List.of());
            pause.set(true);
            var failure = new java.util.concurrent.atomic.AtomicReference<Throwable>();
            AtomicBoolean keptInterrupt = new AtomicBoolean();
            Thread caller = new Thread(() -> {
                try {
                    j.append(1, journalLine(1));
                } catch (Throwable x) {
                    failure.set(x);
                }
                keptInterrupt.set(Thread.currentThread().isInterrupted());
            }, "caller");
            caller.start();
            assertTrue(entered.await(10, TimeUnit.SECONDS));
            caller.interrupt();
            release.countDown();
            caller.join(10_000);
            assertNull(failure.get(), "the append completes: the interrupt never reaches the journal's file");
            assertTrue(keptInterrupt.get(), "the caller keeps its interrupt");
            assertEquals(1, j.status().lastSeq());
            j.append(1, journalLine(2));
        }
        try (MemberJournal j = MemberJournal.open(dir, TENANT, MAX_LINE)) {
            assertEquals(2, j.status().lastSeq());
            assertFalse(j.status().damaged(), "nothing was moved aside");
        }
    }

    private static RedoAppend journalLine(long seq) {
        return RedoAppend.newBuilder().setSeq(seq).setDurability(Durability.DURABILITY_LOCAL)
                .addChanges(RedoChange.newBuilder().setRecordType(TYPE)
                        .setKey(StratumRecordTypes.letsEncryptCertKey("k" + seq)).setOp(RedoOp.REDO_OP_PUT)
                        .setValue(cert("k" + seq, 1).toByteString()).setRevision(seq)).build();
    }

    // -----------------------------------------------------------------------
    // Expiry across members and reigns (stratum#89, D5)
    // -----------------------------------------------------------------------

    /** The generated types with {@link #TYPE} soft-deleting (flagged by expires_at) with a 500 ms grace. */
    private static FlaggedTypes graced() {
        var types = new StratumRecordTypes();
        var base = types.byName(TYPE);
        return new FlaggedTypes(types, new RecordType(TYPE, base.durability(), LetsEncryptCert.parser(),
                base::keyOf, base::namespaceOf, row -> ((LetsEncryptCert) row).getExpiresAt() > 0,
                Duration.ofMillis(500)));
    }

    private static java.util.Set<LetsEncryptCert> scanAll(Node n) {
        java.util.Set<LetsEncryptCert> seen = new java.util.HashSet<>();
        n.store.scan(TYPE, LetsEncryptCert.class, row -> true, seen::add);
        return seen;
    }

    /**
     * D5 across a reign: a row the sequencer hid (a Get forwarded from another member) waited for the clock
     * floor on W members, so after the sequencer crashes, a reign on another member, and a full restart, all
     * with every wall clock behind the deadline, it never comes back: the reign's baseline carries the floor
     * and the new sequencer's time starts there.
     */
    @Test
    @Timeout(300)
    void aHiddenRowStaysHiddenAcrossAReignOnAnotherMemberAndAFullRestart() throws Exception {
        FlaggedTypes types = graced();
        RecordType type = types.byName(TYPE);
        AtomicLong now = new AtomicLong(1000);
        List<Node> nodes = new ArrayList<>();
        for (int i = 0; i < N; i++) {
            nodes.add(startClocked(i, types, now));
        }
        Node seq = settle();
        seq.store.write(WriteOp.put(type, cert("a", 1), type.durability()), "");
        seq.store.write(WriteOp.put(type, cert("b", 0), type.durability()), "");
        var a = type.keyOf(cert("a", 1));
        String ns = cert("a", 1).getNamespace();
        now.set(1500);
        Node other = live.stream().filter(n -> n != seq).findFirst().orElseThrow();
        assertEquals(ProtoException.NOT_FOUND, code(() -> other.store.get(TYPE, a, ns, "")), "hidden at 1500");

        kill(seq);
        now.set(1200);
        Node next = settle(N - 1, N - 1);
        assertEquals(ProtoException.NOT_FOUND, code(() -> next.store.get(TYPE, a, ns, "")),
                "the reign's baseline carries the floor: the new sequencer's time starts at 1500");
        for (Node n : live) {
            assertEquals(java.util.Set.of(cert("b", 0)), scanAll(n), "member " + n.id);
        }
        assertEquals(ProtoException.FAILED_PRECONDITION,
                code(() -> next.store.write(WriteOp.put(type, cert("a", 0), type.durability()), "")), "no undelete");

        nodes.set(nodes.indexOf(seq), restart(seq));
        settle();
        for (Node n : new ArrayList<>(live)) {
            stop(n);
        }
        for (Node n : nodes) {
            restart(n);
        }
        Node again = settle();
        assertEquals(ProtoException.NOT_FOUND, code(() -> again.store.get(TYPE, a, ns, "")), "after a full restart");
        for (Node n : live) {
            assertEquals(java.util.Set.of(cert("b", 0)), scanAll(n), "member " + n.id + " after a full restart");
        }
    }

    /**
     * Purge (stratum#89) across members and reigns: a purge is one journal line acked by W members like any
     * write, so every member's journal folds the row out, the next reign's baseline (on another member, with
     * every wall clock behind the deadline) does not hold it, and neither does a full restart. Undelete after
     * the purge is NOT_FOUND everywhere. Only the sequencer purges.
     */
    @Test
    @Timeout(300)
    void aPurgeIsInEveryMembersJournalAndInEveryLaterReign() throws Exception {
        FlaggedTypes types = graced();
        RecordType type = types.byName(TYPE);
        AtomicLong now = new AtomicLong(1000);
        List<Node> nodes = new ArrayList<>();
        for (int i = 0; i < N; i++) {
            nodes.add(startClocked(i, types, now));
        }
        Node seq = settle();
        long a = seq.store.write(WriteOp.put(type, cert("a", 1), type.durability()), "").getRevision();
        seq.store.write(WriteOp.put(type, cert("b", 0), type.durability()), "");
        var key = type.keyOf(cert("a", 1));
        String ns = cert("a", 1).getNamespace();
        String mapKey = EntryId.mapKey(key);
        now.set(1500);
        Node other = live.stream().filter(n -> n != seq).findFirst().orElseThrow();
        assertEquals(0, other.store.purgeExpired(), "only the sequencer purges");
        assertEquals(a, journalRows(seq).get(mapKey), "nothing purged yet");
        assertEquals(1, seq.store.purgeExpired());
        assertFalse(journalRows(seq).containsKey(mapKey), "the sequencer's own journal holds the purge");
        waitFor(() -> live.stream().noneMatch(n -> {
            try {
                return journalRows(n).containsKey(mapKey);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }));
        for (Node n : live) {
            assertFalse(mapRows(n).containsKey(mapKey), "the maps on member " + n.id);
        }

        kill(seq);
        now.set(1200);
        Node next = settle(N - 1, N - 1);
        for (Node n : live) {
            assertFalse(journalRows(n).containsKey(mapKey), "the reign's baseline on member " + n.id);
            assertEquals(java.util.Set.of(cert("b", 0)), scanAll(n), "member " + n.id);
        }
        assertEquals(ProtoException.NOT_FOUND, code(() -> next.store.get(TYPE, key, ns, "")));
        assertEquals(ProtoException.NOT_FOUND, code(() -> next.store.write(
                WriteOp.replaceIfRevision(type, cert("a", 0), a, type.durability()), "")), "no undelete");
        assertEquals(ProtoException.NOT_FOUND, code(() -> next.store.write(
                WriteOp.replaceIfPresent(type, cert("a", 0), type.durability()), "")), "no undelete");

        nodes.set(nodes.indexOf(seq), restart(seq));
        settle();
        for (Node n : new ArrayList<>(live)) {
            stop(n);
        }
        for (Node n : nodes) {
            restart(n);
        }
        Node again = settle();
        for (Node n : live) {
            assertFalse(journalRows(n).containsKey(mapKey), "member " + n.id + "'s journal after a full restart");
            assertEquals(java.util.Set.of(cert("b", 0)), scanAll(n), "member " + n.id + " after a full restart");
        }
        assertEquals(ProtoException.NOT_FOUND, code(() -> again.store.get(TYPE, key, ns, "")));
    }

    /**
     * A purge hides its row like any hiding answer: before it purges, the sequencer holds the clock floor at
     * the deadline and publishes it to stratum.meta, so a watch on a member whose own clock is behind the
     * deadline also finds the purge's change expired and ends (relists), never receiving the row's bytes.
     */
    @Test
    @Timeout(300)
    void aWatchOnAMemberWhoseClockIsBehindNeverReceivesAPurgedRowsBytes() throws Exception {
        FlaggedTypes types = graced();
        RecordType type = types.byName(TYPE);
        AtomicLong seqNow = new AtomicLong(1000);
        AtomicLong otherNow = new AtomicLong(1000);
        List<Node> nodes = new ArrayList<>();
        nodes.add(startClocked(0, types, seqNow));
        nodes.add(startClocked(1, types, otherNow));
        nodes.add(startClocked(2, types, otherNow));
        Node seq = settle();
        assertEquals(nodes.get(0), seq, "the oldest member");
        Node other = nodes.get(1);
        // The change topic is ordered: once the other member delivers this write, every reign's reset before it
        // has reached its feed too, so no reset ends the watch below.
        long marker = seq.store.write(WriteOp.put(type, cert("z", 0), type.durability()), "").getRevision();
        waitFor(() -> other.store.feed().lastRevision(TYPE) >= marker);
        var watch = other.store.feed().watch(TYPE, null);
        assertEquals(marker, watch.next().revision, "the history since the last reset: the marker");
        seq.store.write(WriteOp.put(type, cert("a", 1), type.durability()), "");
        assertEquals(1500, watch.next().deadlineMs, "the soft deletion, received before its deadline");

        seqNow.set(1500);
        assertEquals(1, seq.store.purgeExpired());
        var ended = assertThrows(io.grpc.StatusRuntimeException.class, watch::next,
                "a member whose clock reads 1000 ends the watch too");
        assertEquals(io.grpc.Status.Code.UNAVAILABLE, ended.getStatus().getCode());
        assertEquals(java.util.Set.of(cert("z", 0)), scanAll(other));
    }

    /**
     * Only the sequencer's time is journalled, so a List on another member leaves out only rows whose
     * deadline the sequencer's time has reached, and only once the journal holds that floor: with the
     * sequencer's clock behind the member's the row is still listed, and once hidden it stays hidden after a
     * full restart behind the deadline.
     */
    @Test
    @Timeout(300)
    void aListOnAnotherMemberHidesOnlyWhatTheSequencersTimeReachedAndTheJournalKeeps() throws Exception {
        FlaggedTypes types = graced();
        RecordType type = types.byName(TYPE);
        AtomicLong seqNow = new AtomicLong(1000);
        AtomicLong otherNow = new AtomicLong(1000);
        List<Node> nodes = new ArrayList<>();
        nodes.add(startClocked(0, types, seqNow));
        nodes.add(startClocked(1, types, otherNow));
        nodes.add(startClocked(2, types, otherNow));
        Node seq = settle();
        assertEquals(nodes.get(0), seq, "the oldest member");
        seq.store.write(WriteOp.put(type, cert("a", 1), type.durability()), "");
        seq.store.write(WriteOp.put(type, cert("b", 0), type.durability()), "");
        Node other = nodes.get(1);

        otherNow.set(1500);
        seqNow.set(1400);
        assertEquals(java.util.Set.of(cert("a", 1), cert("b", 0)), scanAll(other),
                "the sequencer's time has not reached a's deadline");
        seqNow.set(1500);
        assertEquals(java.util.Set.of(cert("b", 0)), scanAll(other), "now it has, and the journal holds 1500");

        for (Node n : new ArrayList<>(live)) {
            stop(n);
        }
        seqNow.set(1200);
        otherNow.set(1200);
        for (Node n : nodes) {
            restart(n);
        }
        Node again = settle();
        for (Node n : live) {
            assertEquals(java.util.Set.of(cert("b", 0)), scanAll(n), "member " + n.id + " after a full restart");
        }
        assertEquals(ProtoException.NOT_FOUND,
                code(() -> again.store.get(TYPE, type.keyOf(cert("a", 1)), cert("a", 1).getNamespace(), "")));
    }

    /**
     * A floor that rode on an ordinary write lets the sequencer hide a row
     * without appending again; another member whose clock is behind must still
     * see the time the sequencer hid it by, also after a reign on a sequencer that
     * lost {@code stratum.meta} (D5).
     */
    @Test
    @Timeout(300)
    void aRowTheSequencerHidStaysHiddenOnAMemberWhoseClockIsBehind() throws Exception {
        FlaggedTypes types = graced();
        RecordType type = types.byName(TYPE);
        AtomicLong seqNow = new AtomicLong(1000);
        AtomicLong otherNow = new AtomicLong(1000);
        List<Node> nodes = new ArrayList<>();
        nodes.add(startClocked(0, types, seqNow));
        nodes.add(startClocked(1, types, otherNow));
        nodes.add(startClocked(2, types, otherNow));
        Node seq = settle();
        assertEquals(nodes.get(0), seq, "the oldest member");
        seq.store.write(WriteOp.put(type, cert("a", 1), type.durability()), "");
        seq.store.write(WriteOp.put(type, cert("b", 0), type.durability()), "");
        Node other = nodes.get(1);

        // c's append carries the sequencer's time, 1600, past a's deadline (1500).
        seqNow.set(1600);
        seq.store.write(WriteOp.put(type, cert("c", 0), type.durability()), "");
        assertEquals(java.util.Set.of(cert("b", 0), cert("c", 0)), scanAll(seq), "the sequencer hides a");
        assertEquals(java.util.Set.of(cert("b", 0), cert("c", 0)), scanAll(other),
                "a member whose clock reads 1000 does not show a again");

        // stratum.meta is lost and the same sequencer reigns again: the floor is published again.
        seq.hz.getMap(RecordStore.META_MAP).clear();
        seq.log.reset();
        assertEquals(seq, settle());
        assertEquals(java.util.Set.of(cert("b", 0), cert("c", 0)), scanAll(nodes.get(2)),
                "after a reign that found stratum.meta empty");
    }

    /**
     * D5 across members while {@code stratum.meta} refuses the clock floor: no reader is told a row is hidden
     * while a member whose clock is behind could still show it. Every answer that would hide the row fails
     * UNAVAILABLE until the floor is published; reads that hide nothing still answer.
     */
    @Test
    @Timeout(300)
    void aRowAReaderWasToldIsHiddenNeverShowsOnALaggingMemberWhileTheFloorPublishFails() throws Exception {
        FlaggedTypes types = graced();
        RecordType type = types.byName(TYPE);
        AtomicLong seqNow = new AtomicLong(1000);
        AtomicLong readerNow = new AtomicLong(1000);
        AtomicLong laggingNow = new AtomicLong(1000);
        List<Node> nodes = new ArrayList<>();
        nodes.add(startClocked(0, types, seqNow));
        nodes.add(startClocked(1, types, readerNow));
        nodes.add(startClocked(2, types, laggingNow));
        Node seq = settle();
        assertEquals(nodes.get(0), seq, "the oldest member");
        Node reader = nodes.get(1);
        Node lagging = nodes.get(2);
        seq.store.write(WriteOp.put(type, cert("a", 1), type.durability()), "");
        seq.store.write(WriteOp.put(type, cert("b", 0), type.durability()), "");
        // c's append carries the sequencer's time, 1600, past a's deadline (1500): the acked floor hides a.
        seqNow.set(1600);
        readerNow.set(1600);
        seq.store.write(WriteOp.put(type, cert("c", 0), type.durability()), "");
        String ns = cert("a", 1).getNamespace();
        var a = type.keyOf(cert("a", 1));
        var b = type.keyOf(cert("b", 0));

        com.hazelcast.map.IMap<String, Long> meta = seq.hz.getMap(RecordStore.META_MAP);
        String interceptor = meta.addInterceptor(new RecordStoreTest.MetaRefuses());
        RecordStoreTest.MetaRefuses.ARMED.set(true);
        try {
            Map<String, java.util.concurrent.Callable<Boolean>> hiding = new LinkedHashMap<>();
            hiding.put("a page on the sequencer", () -> !scanAll(seq).contains(cert("a", 1)));
            hiding.put("a Get on the sequencer", () -> hidesByNotFound(() -> seq.store.get(TYPE, a, ns, "")));
            hiding.put("a page on a member whose clock reached the deadline",
                    () -> !scanAll(reader).contains(cert("a", 1)));
            hiding.put("a Get through another member", () -> hidesByNotFound(() -> reader.store.get(TYPE, a, ns, "")));
            for (Map.Entry<String, java.util.concurrent.Callable<Boolean>> read : hiding.entrySet()) {
                boolean toldHidden;
                try {
                    toldHidden = read.getValue().call();
                } catch (ProtoException refused) {
                    assertEquals(ProtoException.UNAVAILABLE, refused.getCode(), read.getKey() + ": " + refused);
                    toldHidden = false;
                }
                if (toldHidden) {
                    assertFalse(scanAll(lagging).contains(cert("a", 1)),
                            read.getKey() + " answered a hidden, so a member whose clock reads 1000 must not show it");
                }
                assertFalse(toldHidden, read.getKey() + " fails UNAVAILABLE while the floor cannot be published");
            }
            // A floor is owed now. Reads that hide nothing never touch the publish.
            assertEquals(java.util.Set.of(cert("a", 1), cert("b", 0), cert("c", 0)), scanAll(lagging),
                    "a page that hides nothing answers; nobody was told a is hidden");
            assertEquals(0, seq.store.get(TYPE, b, ns, "").deletedAtMs, "a Get of a live row on the sequencer");
            assertEquals(0, reader.store.get(TYPE, b, ns, "").deletedAtMs, "a Get of a live row through a member");
        } finally {
            RecordStoreTest.MetaRefuses.ARMED.set(false);
            meta.removeInterceptor(interceptor);
        }
        assertEquals(java.util.Set.of(cert("b", 0), cert("c", 0)), scanAll(seq), "the floor publishes, a is hidden");
        assertEquals(1600L, meta.get(RecordStore.CLOCK_FLOOR));
        assertEquals(java.util.Set.of(cert("b", 0), cert("c", 0)), scanAll(lagging),
                "the member whose clock reads 1000 hides a too");
    }

    /** Whether {@code get} answered NOT_FOUND (the row hidden); a row it returns is shown. */
    private static boolean hidesByNotFound(Runnable get) {
        try {
            get.run();
            return false;
        } catch (ProtoException e) {
            if (e.getCode() == ProtoException.NOT_FOUND) {
                return true;
            }
            throw e;
        }
    }

    /** A write caught by a pending reign fails at once; it does not wait out the ack timeout. */
    @Test
    @Timeout(120)
    void aWriteCaughtByAPendingReignFailsAtOnce() throws Exception {
        startAll();
        Node seq = settle();
        long last = seq.journal.status().lastSeq();
        seq.log.reset();
        CompletableFuture<Void> acked = seq.log.append(RedoAppend.newBuilder().setSeq(last + 1)
                .setDurability(Durability.DURABILITY_LOCAL).build());
        ExecutionException refused = assertThrows(ExecutionException.class, () -> acked.get(2, TimeUnit.SECONDS));
        assertTrue(refused.getCause() instanceof IllegalStateException, refused.getCause().toString());
    }

    // -----------------------------------------------------------------------
    // MEMORY rows and deletion stamps
    // -----------------------------------------------------------------------

    @Test
    @Timeout(240)
    void memoryRowsAreNotRecoveredAndDeletionStampsAre() throws Exception {
        var memory = new CompactedRevisionTest.MemoryCerts();
        List<Node> nodes = new ArrayList<>();
        AtomicLong now = new AtomicLong(5000);
        for (int i = 0; i < N; i++) {
            nodes.add(start(i, new AtomicBoolean(), memory, now));
        }
        settle();
        write(nodes.get(0).store, put(cert("mem", 1)));
        assertTrue(journalRows(nodes.get(0)).isEmpty(), "a MEMORY row is never journalled");
        for (Node n : new ArrayList<>(live)) {
            stop(n);
        }
        for (Node n : nodes) {
            restart(n);
        }
        settle();
        assertNull(live.get(0).hz.getMap(TYPE).get("mem"), "a MEMORY row is not recovered");
        for (Node n : new ArrayList<>(live)) {
            stop(n);
        }

        // A soft deletion is stamped on the production path, kept with the row in memory, and recovered.
        var types = new StratumRecordTypes();
        var base = types.byName(TYPE);
        var flagged = new RecordType(TYPE, base.durability(), LetsEncryptCert.parser(),
                base::keyOf, base::namespaceOf, row -> ((LetsEncryptCert) row).getExpiresAt() > 0);
        var flaggedTypes = new FlaggedTypes(types, flagged);
        nodes.clear();
        for (int i = 0; i < N; i++) {
            nodes.add(start(10 + i, new AtomicBoolean(), flaggedTypes, now));
        }
        Node seq = settle();
        var key = flagged.keyOf(cert("d", 1));
        seq.store.write(WriteOp.put(flagged, cert("d", 1), flagged.durability()), "");
        Node other = live.stream().filter(n -> n != seq).findFirst().orElseThrow();
        assertEquals(5000, other.store.get(TYPE, key, RecordStoreTest.cert("d", 1).getNamespace(), "").deletedAtMs,
                "kept with the row and answered through the sequencer");
        for (Node n : new ArrayList<>(live)) {
            stop(n);
        }
        now.set(9000);
        for (Node n : nodes) {
            restart(n);
        }
        Node again = settle();
        assertEquals(5000, again.store.get(TYPE, key, cert("d", 1).getNamespace(), "").deletedAtMs,
                "the stamp survives a full stop");
    }

    /** The generated types with {@link #TYPE} replaced by a soft-deleting one. */
    private static final class FlaggedTypes implements RecordTypes {
        private final StratumRecordTypes generated;
        private final RecordType flagged;
        private final List<RecordType> all = new ArrayList<>();

        FlaggedTypes(StratumRecordTypes generated, RecordType flagged) {
            this.generated = generated;
            this.flagged = flagged;
            for (RecordType g : generated.all()) {
                all.add(g.fullName().equals(TYPE) ? flagged : g);
            }
        }

        @Override
        public List<RecordType> all() { return all; }

        @Override
        public RecordType byName(String fullName) {
            return TYPE.equals(fullName) ? flagged : generated.byName(fullName);
        }

        @Override
        public WriteOp decode(Query.RecordOp op)
                throws ProtoException {
            return generated.decode(op);
        }
    }

    // -----------------------------------------------------------------------

    private static Path tailOf(Path dir) throws IOException {
        try (Stream<Path> files = Files.list(dir)) {
            return files.filter(p -> p.getFileName().toString().matches("stratum\\.\\d+\\.\\d+\\.log"))
                    .findFirst().orElseThrow();
        }
    }

    private static void deleteTree(Path dir) throws IOException {
        try (Stream<Path> files = Files.walk(dir)) {
            for (Path p : files.sorted(java.util.Comparator.reverseOrder()).toList()) {
                Files.delete(p);
            }
        }
        Files.createDirectories(dir);
    }

    /** Changes a digit of the first line's revision: its checksum no longer matches. */
    private static void damage(Path tail) throws IOException {
        List<String> lines = Files.readAllLines(tail);
        String line = lines.get(1);
        lines.set(1, line.replaceFirst("\"revision\":\"?(\\d)", "\"revision\":\"9"));
        assertFalse(lines.get(1).equals(line), "the test damaged the line");
        Files.write(tail, lines);
    }

    private static void waitFor(java.util.function.BooleanSupplier cond) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 60_000;
        while (!cond.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("timed out");
            }
            Thread.sleep(20);
        }
    }

    /** Waits for {@code cond} while {@code writes} runs; a writer that stopped fails the test with its cause. */
    private static void waitForWrites(Future<?> writes, java.util.function.BooleanSupplier cond) throws Exception {
        long deadline = System.currentTimeMillis() + 60_000;
        while (!cond.getAsBoolean()) {
            if (writes.isDone()) {
                writes.get();
                throw new AssertionError("the writer stopped");
            }
            if (System.currentTimeMillis() > deadline) {
                StringBuilder dump = new StringBuilder("timed out; threads:\n");
                Thread.getAllStackTraces().forEach((t, stack) -> {
                    dump.append(t.getName()).append(' ').append(t.getState()).append('\n');
                    for (StackTraceElement f : stack) {
                        dump.append("    at ").append(f).append('\n');
                    }
                });
                throw new AssertionError(dump.toString());
            }
            Thread.sleep(20);
        }
    }
}
