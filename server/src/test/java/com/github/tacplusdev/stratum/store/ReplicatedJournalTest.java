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
import static org.junit.jupiter.api.Assertions.assertNotNull;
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
import java.util.Iterator;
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

import com.github.tacplusdev.stratum.StratumRecordMaps;
import com.github.tacplusdev.stratum.StratumRecordTypes;
import com.github.tacplusdev.stratum.StratumStores;
import com.github.tacplusdev.stratum.hazelcast.MemberNetwork;
import com.github.tacplusdev.stratum.hazelcast.StratumMapConfig;
import com.github.tacplusdev.stratum.model.chassis.backoff.Backoff;
import com.github.tacplusdev.stratum.model.chassis.configpush.ConfigPushFeed;
import com.github.tacplusdev.stratum.model.chassis.configpush.ConfigPushPublisher;
import com.github.tacplusdev.stratum.model.types.services.letsencrypt.Letsencrypt.LetsEncryptCert;
import com.github.tacplusdev.stratum.model.types.sys.configpush.Configpush;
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
    /** Synchronous backups per map for the members a test starts. */
    private int backups = 1;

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
        /** Run once, on the thread that takes it, as this member's store takes its next entry lock. */
        final java.util.concurrent.atomic.AtomicReference<Runnable> onLock =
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
        Config cfg = StratumMapConfig.build(TENANT, MemberNetwork.alone(new InetSocketAddress("127.0.0.1", 5701)),
                backups, null);
        cfg.setClusterName(cluster);
        cfg.getNetworkConfig().getMemberAddressProviderConfig().setEnabled(false);
        cfg.getNetworkConfig().setPort(5901).setPortAutoIncrement(true);
        cfg.getNetworkConfig().getJoin().getTcpIpConfig().addMember("127.0.0.1");
        cfg.getUserContext().put(ReplicatedJournal.USER_CONTEXT_KEY, n.journal);
        n.hz = Hazelcast.newHazelcastInstance(cfg);
        n.log = new ReplicatedJournal(n.hz, n.journal, N, W, Duration.ofSeconds(5));
        EntryLocks locks = new EntryLocks(entry -> {
            Runnable locked = n.onLock.getAndSet(null);
            if (locked != null) {
                locked.run();
            }
        });
        n.store = monoIsNow
                ? new RecordStore(n.hz, types, n.log, Duration.ofSeconds(5), locks, t -> { }, now::get,
                        now::get, RecordStore.DEFAULT_CLOCK_MAX_FORWARD, RecordStore.DEFAULT_CLOCK_CATCH_UP_PERCENT)
                : new RecordStore(n.hz, types, n.log, Duration.ofSeconds(5), locks, t -> { }, now::get);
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

    /**
     * Restore quiesced copies onto empty directories after losing every original. Check the copy of each
     * journal against the cut before a new reign can repair a stale member and hide an incomplete copy.
     * This is the local half of stratum#87, not a CSI snapshot or a Kernel restore authorization.
     */
    @Test
    @Timeout(300)
    void restoreThreeCopiedClaimsFromTheSameBaselineAndTail() throws Exception {
        startAll();
        RecordStore first = settle().store;
        long a = write(first, put(cert("a", 1)));
        write(first, put(cert("gone", 2)));
        for (Node n : new ArrayList<>(live)) {
            stop(n);
        }

        // The next reign folds a and gone into the baseline. The delete and atomic Apply are in the tail.
        List<Node> nodes = startAll();
        Node seq = settle();
        write(seq.store, delete("gone"));
        var both = seq.store.apply(ops(insert(cert("b", 3)), insert(cert("c", 4))));
        long c = both.getResults(1).getRevision();
        var acked = Map.of("a", a, "b", both.getResults(0).getRevision(), "c", c);
        assertEverywhere(acked);
        var point = seq.journal.status();
        var entries = seq.journal.entries();
        for (Node n : nodes) {
            stop(n);
        }

        Path backup = Files.createDirectory(root.resolve("backup"));
        for (Node n : nodes) {
            copyClaim(n.dir, Files.createDirectory(backup.resolve(n.dir.getFileName())));
            deleteTree(n.dir);
        }
        for (Node n : nodes) {
            Path saved = backup.resolve(n.dir.getFileName());
            copyClaim(saved, n.dir);
            if (n == seq) {
                // A baseline without its tail may still open cleanly. It must not pass for this cut.
                Path tail = tailOf(n.dir);
                Files.delete(tail);
                try (var stale = MemberJournal.open(n.dir, TENANT, MAX_LINE)) {
                    assertTrue(stale.status().lastSeq() < point.lastSeq());
                }
                Files.copy(saved.resolve(tail.getFileName()), tail);
            }
            try (var restored = MemberJournal.open(n.dir, TENANT, MAX_LINE)) {
                assertEquals(point, restored.status(), "member " + n.id);
                assertEquals(entries, restored.entries(), "member " + n.id);
            }
        }

        startAll();
        assertEverywhere(acked);
        for (Node n : live) {
            assertEquals(cert("a", 1), n.hz.getMap(TYPE).get("a"));
            assertEquals(cert("b", 3), n.hz.getMap(TYPE).get("b"));
            assertEquals(cert("c", 4), n.hz.getMap(TYPE).get("c"));
            assertNull(n.hz.getMap(TYPE).get("gone"));
        }
        assertTrue(write(settle().store, put(cert("d", 5))) > c);
        // The restored members write to the replacement directories only.
        for (Node n : nodes) {
            try (var saved = MemberJournal.open(backup.resolve(n.dir.getFileName()), TENANT, MAX_LINE)) {
                assertEquals(entries, saved.entries());
            }
        }
    }

    private static void copyClaim(Path from, Path to) throws IOException {
        try (Stream<Path> files = Files.list(from)) {
            for (Path file : files.toList()) {
                Files.copy(file, to.resolve(file.getFileName()));
            }
        }
    }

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
        try (MemberJournal stopped = MemberJournal.open(nodes.get(2).dir, TENANT, MAX_LINE)) {
            assertTrue(nodes.get(1).journal.status().epoch() > stopped.status().epoch());
        }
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
    void aReplacedJournalCannotSpeakForTheVolume() throws Exception {
        Path dir = Files.createDirectories(root.resolve("handoff"));
        MemberJournal old = MemberJournal.open(dir, TENANT, MAX_LINE);
        try (old) {
            assertTrue(old.promise(1).accepted());
            old.install(1, 0, List.of());
            old.reigned(1, java.util.Set.of("old"));
            assertTrue(old.ready());
            assertThrows(IOException.class, () -> MemberJournal.open(dir, TENANT, MAX_LINE));
        }
        try (MemberJournal replacement = MemberJournal.open(dir, TENANT, MAX_LINE)) {
            assertTrue(replacement.promise(2).accepted());
            replacement.install(2, 0, List.of());
            assertFalse(old.ready());
            // A late completion of the old reign cannot authorize reads again.
            old.reigned(1, java.util.Set.of("old"));
            assertEquals(0, old.completed().epoch());
            assertThrows(IOException.class, old::status);
            assertThrows(IOException.class, () -> old.installChunk("late", 1, 0, List.of(), false));
            assertThrows(IOException.class, () -> old.install(1, 0, List.of()));
            RedoAppend line = RedoAppend.newBuilder().setSeq(1).setDurability(Durability.DURABILITY_LOCAL)
                    .addChanges(RecordStoreTest.deleteChange("late", 1)).build();
            assertThrows(IOException.class, () -> old.append(1, line));
        }
        try (MemberJournal reopened = MemberJournal.open(dir, TENANT, MAX_LINE)) {
            assertEquals(2, reopened.status().epoch());
            assertEquals(0, reopened.status().lastSeq());
        }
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
     * again, under a backoff, until it is told, however many calls fail first (its reads wait for it,
     * stratum#110 review); no new reign follows and the store stays in sync meanwhile. The calls fail for 20 s,
     * past the fifth call (15 s after the first), where telling once stopped.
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
        Thread.sleep(20_000);
        assertTrue(seq.store.inSync(), "a missed reign-complete call starts no reign");
        assertFalse(late.log.ready());
        assertFalse(late.store.readable(), "a member not told the reign is complete serves no read");
        late.hz.getUserContext().put(ReplicatedJournal.USER_CONTEXT_KEY, late.journal);
        waitFor(late.log::ready);
        assertTrue(late.store.readable(), "told the reign is complete, it serves reads");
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
    // Watch continuity across members and restarts (tacplus#1277)
    // -----------------------------------------------------------------------

    private static final String SLICE = StratumRecordTypes.CONFIGPUSH_TENANT_SLICE_RECORD.fullName();

    /** The generated plane over {@code n}'s store, as the generated ServiceManager builds it. */
    private static StratumRecordMaps plane(Node n) {
        StratumStores stores = new StratumStores(n.hz);
        Map<String, StratumRecordMaps.Handle> registry = new ConcurrentHashMap<>();
        return new StratumRecordMaps(() -> stores, () -> n.store, () -> registry);
    }

    /** {@code open}, retried while the member does not serve reads yet (UNAVAILABLE), as a watcher retries. */
    private static <T> T whenReadable(java.util.concurrent.Callable<T> open) throws Exception {
        long deadline = System.currentTimeMillis() + 60_000;
        while (true) {
            try {
                return open.call();
            } catch (ProtoException e) {
                if (e.getCode() != ProtoException.UNAVAILABLE || System.currentTimeMillis() > deadline) {
                    throw e;
                }
                Thread.sleep(50);
            }
        }
    }

    /** Creates slice field 1 through the slice writer on {@code s}; its revision. */
    private static long createSlice(RecordStore s) {
        return new TenantSliceWriter(() -> s).createTenantSliceRecord(null,
                Configpush.CreateTenantSliceRecordRequest.newBuilder()
                        .setItem(Configpush.TenantSliceRecord.newBuilder().setSliceField(1)
                                .setValue(com.google.protobuf.ByteString.copyFromUtf8("settings")))
                        .setTargetTenant(TENANT).build()).getRevision();
    }

    /**
     * After the last row of a type is deleted, the generated Watch&lt;T&gt;Changes on every member answers with an
     * empty snapshot (an iterator, never null) at a revision no lower than the deletion, so a receiver may drop
     * what it holds that the snapshot does not. The same after a full stop and restart of all three members,
     * where no member's change feed has delivered anything yet: at revision 0 a receiver keeps what it holds
     * (tacplus#1285), and a deleted row would outlive the restart. Both shapes of the generated watch: the
     * namespace-free config push record, which the store's own feed watches, and a namespaced record.
     */
    @Test
    @Timeout(300)
    void afterTheLastRowIsDeletedEveryMembersSnapshotIsEmptyAtAPositiveRevisionAlsoAfterAFullRestart()
            throws Exception {
        List<Node> nodes = startAll();
        Node seq = settle();
        long created = createSlice(seq.store);
        long sliceGone = new TenantSliceWriter(() -> seq.store).deleteTenantSliceRecord(null,
                Configpush.DeleteTenantSliceRecordRequest.newBuilder().setSliceField(1)
                        .setExpectedRevision(created).setTargetTenant(TENANT).build()).getRevision();
        write(seq.store, put(cert("a", 1)));
        long certGone = write(seq.store, delete("a"));
        for (Node n : live) {
            waitFor(() -> n.store.feed().lastRevision(TYPE) >= certGone);
        }
        assertEverySnapshotIsEmptyFrom(sliceGone, certGone, "");

        for (Node n : new ArrayList<>(live)) {
            stop(n);
        }
        for (Node n : nodes) {
            restart(n);
        }
        settle();
        assertEverySnapshotIsEmptyFrom(sliceGone, certGone, " after a full restart");

        // On every member, a caller disconnected before the delete must be told to relist even if the
        // feed stays idle. The new snapshot's cursor must then be resumable, including on a peer.
        for (Node n : live) {
            StratumRecordMaps plane = plane(n);
            var req = Query.WatchTenantSliceRecordChangesRequest.newBuilder().setTargetTenant(TENANT).build();
            var stale = req.toBuilder().setFromRevision(created).build();
            var error = assertThrows(ProtoException.class,
                    () -> whenReadable(() -> plane.watchTenantSliceRecordChanges(null, stale)), "member " + n.id);
            assertEquals(ProtoException.OUT_OF_RANGE, error.getCode(), "member " + n.id);
            var snapshot = whenReadable(() -> plane.watchTenantSliceRecordChanges(null, req));
            var resume = req.toBuilder().setFromRevision(snapshot.revision).build();
            assertEquals(snapshot.revision,
                    whenReadable(() -> plane.watchTenantSliceRecordChanges(null, resume)).revision);
        }
    }

    @Test
    @Timeout(300)
    void aLostReplayFloorDoesNotLetTheNextSequencerReuseAColdSnapshotCursor() throws Exception {
        List<Node> nodes = startAll();
        write(settle().store, put(cert("a", 1)));
        for (Node n : new ArrayList<>(live)) {
            stop(n);
        }
        for (Node n : nodes) {
            restart(n);
        }
        Node seq = settle();
        Node peer = live.stream().filter(n -> n != seq).findFirst().orElseThrow();
        long cursor = whenReadable(() -> peer.store.watchRevision(TYPE, 0, () -> 0));
        assertTrue(cursor > 0);
        // A sequencer can die after withdrawing the floor and before publishing its replacement.
        seq.hz.getMap(RecordStore.META_MAP).remove(RecordStore.WATCH_FLOOR);
        assertEquals(ProtoException.UNAVAILABLE, assertThrows(ProtoException.class,
                () -> peer.store.watchRevision(TYPE, cursor, () -> 0)).getCode());
        stop(seq);
        long gone = write(settle().store, delete("a"));
        assertTrue(gone > cursor, "the next write must not reuse the old snapshot cursor");
        waitFor(() -> peer.store.feed().lastRevision(TYPE) >= gone);
        assertEquals(gone, peer.store.watchRevision(TYPE, cursor, () -> 0));
        var changes = peer.store.feed().watch(TYPE, null, peer.store.feed().generation(), cursor);
        try {
            assertEquals(gone, changes.next().revision);
        } finally {
            ((AutoCloseable) changes).close();
        }
    }

    private void assertEverySnapshotIsEmptyFrom(long sliceGone, long certGone, String when) throws Exception {
        for (Node n : live) {
            StratumRecordMaps plane = plane(n);
            String member = "member " + n.id + when;
            var slices = whenReadable(() -> plane.watchTenantSliceRecordChanges(null,
                    Query.WatchTenantSliceRecordChangesRequest.newBuilder().setTargetTenant(TENANT).build()));
            assertNotNull(slices.snapshot, member + ": an empty snapshot is an iterator, never null");
            assertFalse(slices.snapshot.hasNext(), member + ": the slice was deleted");
            assertTrue(slices.revision >= sliceGone,
                    member + ": the slices' snapshot is at " + slices.revision + ", the deletion at " + sliceGone);
            var certs = whenReadable(() -> plane.watchLetsEncryptCertChanges(null,
                    Query.WatchLetsEncryptCertChangesRequest.newBuilder()
                            .setNamespace(cert("a", 1).getNamespace()).build()));
            assertNotNull(certs.snapshot, member + ": an empty snapshot is an iterator, never null");
            assertFalse(certs.snapshot.hasNext(), member + ": the cert was deleted");
            assertTrue(certs.revision >= certGone,
                    member + ": the certs' snapshot is at " + certs.revision + ", the deletion at " + certGone);
        }
    }

    /**
     * The store's own config push feed watches again once its watch ends, with no write to wake it. A reign
     * after the sequencer leaves rebuilds the maps and ends every watch on every member, and each surviving
     * member's feed (the generated ConfigPushFeed over the generated plane, wired as the generated
     * ServiceManager wires it) opens a new watch with a complete snapshot and holds exactly one subscription
     * of the store's feed: the ended one is closed. Nothing is written after the feeds start.
     */
    @Test
    @Timeout(300)
    void anIdleInternalFeedWatchesAgainWhenAReignEndsItsWatch() throws Exception {
        List<Node> nodes = startAll();
        Node seq = settle();
        long created = createSlice(seq.store);
        // The change topic is ordered: once every member delivers this write, every earlier reign's reset has
        // reached its feed too, so only the reign below ends the feeds' watches.
        for (Node n : live) {
            waitFor(() -> n.store.feed().lastRevision(SLICE) >= created);
        }
        ConfigPushPublisher publisher = new ConfigPushPublisher(Map.of(),
                (owner, acks) -> { throw new AssertionError("no owner is registered"); }, (task, delay) -> { });
        Map<Integer, List<Long>> watched = new ConcurrentHashMap<>();
        List<ConfigPushFeed> feeds = new ArrayList<>();
        try {
            for (Node n : nodes) {
                List<Long> revisions = new java.util.concurrent.CopyOnWriteArrayList<>();
                watched.put(n.id, revisions);
                ConfigPushFeed feed = feed(n, publisher, revisions);
                feeds.add(feed);
                feed.start();
            }
            Map<Integer, Integer> before = new LinkedHashMap<>();
            for (Node n : nodes) {
                waitFor(() -> !watched.get(n.id).isEmpty() && n.store.feed().watchers() == 1);
                before.put(n.id, watched.get(n.id).size());
            }

            stop(seq);
            settle(2, 2);
            for (Node n : live) {
                List<Long> revisions = watched.get(n.id);
                waitFor(() -> revisions.size() > before.get(n.id) && n.store.feed().watchers() == 1);
                long last = revisions.get(revisions.size() - 1);
                assertTrue(last >= created, "member " + n.id + "'s new watch's snapshot is at " + last);
            }
        } finally {
            feeds.forEach(ConfigPushFeed::close);
            publisher.close();
        }
    }

    /**
     * A member's snapshot revision is the last applied revision read before its scan, never one read after it: a
     * write applied while another member scans is above that member's snapshot revision, so the watch hands it on
     * after the snapshot instead of skipping it.
     */
    @Test
    @Timeout(180)
    void aWriteAppliedDuringAnotherMembersScanIsAboveThatMembersSnapshotRevision() throws Exception {
        startAll();
        Node seq = settle();
        Node peer = live.stream().filter(n -> n != seq).findFirst().orElseThrow();
        long before = write(seq.store, put(cert("a", 1)));
        long[] landed = new long[1];
        long revision = peer.store.watchRevision(TYPE, 0, () -> {
            landed[0] = write(seq.store, put(cert("b", 2)));
            return 0;
        });
        assertTrue(revision >= before, "the snapshot is at " + revision + ", the write before it at " + before);
        assertTrue(revision < landed[0], "the snapshot is at " + revision + ", the write during its scan at "
                + landed[0] + ": the watch would skip that write");
    }

    /**
     * While a reign has not rebuilt the maps, no member serves a read. Two members crash at once, so with one
     * backup the maps lose the partitions only they held, while stratum.meta can keep the last applied revision
     * and the replayed mark. A member that joins on a new, empty claim makes no read quorum with the survivor, so
     * the reign that would rebuild the maps cannot run yet. Neither member may answer a watch with a snapshot
     * that is missing rows, at a positive revision (a tacplus#1285 receiver drops the missing rows and keeps that
     * revision), or a Get with NOT_FOUND for a row that is only lost. Each refuses UNAVAILABLE, which the
     * generated watcher retries, until the reign's replay has completed. Then every member serves every row.
     */
    @Test
    @Timeout(300)
    void noMemberServesAReadWhileTheMapsAwaitTheReignThatRebuildsThem() throws Exception {
        List<Node> nodes = startAll();
        Node seq = settle();
        Map<String, Long> acked = new LinkedHashMap<>();
        for (int i = 0; i < 40; i++) {
            acked.put("r" + i, write(seq.store, put(cert("r" + i, i + 1))));
        }
        // Once the partitions have migrated off the first member, the survivor owns the replayed mark's partition,
        // so the mark outlives the loss and a member that joins finds the store replayed.
        waitFor(() -> balanced(seq));
        java.util.UUID owner = seq.hz.getPartitionService().getPartition(RecordStore.REPLAYED).getOwner().getUuid();
        Node survivor = nodes.stream().filter(n -> n.hz.getCluster().getLocalMember().getUuid().equals(owner))
                .findFirst().orElseThrow();
        List<Node> lost = nodes.stream().filter(n -> n != survivor).toList();
        for (Node n : lost) {
            kill(n);
        }
        waitFor(() -> survivor.hz.getCluster().getMembers().size() == 1);
        waitFor(() -> survivor.hz.getMap(TYPE).size() < acked.size());
        List<String> missing = acked.keySet().stream().filter(k -> survivor.hz.getMap(TYPE).get(k) == null).toList();
        deleteTree(lost.get(0).dir);
        Node joined = restart(lost.get(0));
        waitFor(() -> survivor.hz.getCluster().getMembers().size() == 2
                && joined.hz.getCluster().getMembers().size() == 2);

        assertNoReadServed(List.of(Map.entry(survivor, "the survivor"),
                Map.entry(joined, "the member on an empty claim")), survivor, acked, missing);

        restart(lost.get(1));
        settle();
        assertEveryRowServed(acked, missing);
    }

    /**
     * With no backup (STRATUM_BACKUP_COUNT=0, which is supported), one member's crash loses its partitions. The
     * member that outlives it and is not the sequencer refuses reads as soon as the cluster's members change,
     * though its journal still holds the last completed reign until the next reign's promise reaches it, and so
     * does the sequencer, whatever its membership listener has run (by the time the member count is 2 it may
     * have run, so the peer's legs carry the proof); a watch whose scan the crash lands in is refused too. These
     * tests run no keeper, so no reign starts and the window stays open until the crashed member returns.
     */
    @Test
    @Timeout(300)
    void withNoBackupTheMembersThatOutliveACrashServeNoReadBeforeTheNextReign() throws Exception {
        backups = 0;
        List<Node> nodes = startAll();
        Node seq = settle();
        Map<String, Long> acked = new LinkedHashMap<>();
        for (int i = 0; i < 40; i++) {
            acked.put("r" + i, write(seq.store, put(cert("r" + i, i + 1))));
        }
        // Once the partitions have migrated off the first member, the crashed member owns some and not the
        // replayed mark's, so the mark outlives the crash.
        waitFor(() -> balanced(seq));
        java.util.UUID owner = seq.hz.getPartitionService().getPartition(RecordStore.REPLAYED).getOwner().getUuid();
        Node crashed = nodes.stream().filter(n -> n != seq && !n.hz.getCluster().getLocalMember().getUuid()
                .equals(owner)).findFirst().orElseThrow();
        Node peer = nodes.stream().filter(n -> n != seq && n != crashed).findFirst().orElseThrow();
        // The crash lands while the peer's watch scans: the snapshot is refused after the scan.
        ProtoException midScan = assertThrows(ProtoException.class, () -> peer.store.watchRevision(TYPE, 0, () -> {
            kill(crashed);
            try {
                waitFor(() -> peer.hz.getCluster().getMembers().size() == 2 && seq.hz.getMap(TYPE).size() < 40);
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
            return 0;
        }));
        assertEquals(ProtoException.UNAVAILABLE, midScan.getCode(), "a watch whose scan a crash lands in");
        waitFor(() -> seq.hz.getCluster().getMembers().size() == 2);
        List<String> missing = acked.keySet().stream().filter(k -> seq.hz.getMap(TYPE).get(k) == null).toList();
        assertTrue(peer.log.ready(), "no reign's promise has reached the peer");
        assertNoReadServed(List.of(Map.entry(peer, "the peer"), Map.entry(seq, "the sequencer")), seq, acked, missing);

        restart(crashed);
        settle();
        assertEveryRowServed(acked, missing);
    }

    /**
     * A read that a whole reign spans is refused, though reads are open again when it ends (stratum#110 review,
     * items 1 and 3). With no backup one crash loses the crashed member's partitions, so the maps hold fewer
     * rows until the reign of the two members left rebuilds them and reopens reads, all before the read ends.
     * Inside a watch's snapshot supplier the maps are seen short mid-read; inside a scan that is not a watch's
     * the reign runs while the scan hands on rows it read before the crash (IMap.values() reads them at once).
     * Each is refused: the reign it started under is no longer the one reads are served under.
     */
    @Test
    @Timeout(300)
    void aReadThatAWholeReignSpansIsRefused() throws Exception {
        backups = 0;
        List<Node> nodes = startAll();
        Node seq = settle();
        Map<String, Long> acked = new LinkedHashMap<>();
        for (int i = 0; i < 40; i++) {
            acked.put("r" + i, write(seq.store, put(cert("r" + i, i + 1))));
        }
        waitFor(() -> balanced(seq));
        Node peer = nodes.stream().filter(n -> n != seq).findFirst().orElseThrow();
        Node crashed = nodes.stream().filter(n -> n != seq && n != peer).findFirst().orElseThrow();
        int[] held = new int[1];
        ProtoException watch = assertThrows(ProtoException.class, () -> peer.store.watchRevision(TYPE, 0, () -> {
            held[0] = crashAndReign(crashed, peer, acked.size());
            return 0;
        }));
        assertTrue(held[0] < acked.size(), "the maps held " + held[0] + " of " + acked.size() + " rows mid-scan");
        assertEquals(ProtoException.UNAVAILABLE, watch.getCode(), "a watch whose scan a reign spans");

        Node back = restart(crashed);
        settle();
        waitFor(() -> balanced(seq));
        AtomicBoolean first = new AtomicBoolean(true);
        ProtoException scan = assertThrows(ProtoException.class, () -> peer.store.scan(TYPE, LetsEncryptCert.class,
                row -> true, row -> {
                    if (first.getAndSet(false)) {
                        crashAndReign(back, peer, acked.size());
                    }
                }));
        assertEquals(ProtoException.UNAVAILABLE, scan.getCode(), "a scan a reign spans: " + scan.getMessage());
        assertEveryRowServed(acked, List.of());
    }

    /**
     * Crashes {@code crashed} and waits until {@code reader}'s maps have lost its partitions, then for a reign of
     * the members left to complete and reopen reads on {@code reader}; answers how many of {@code rows} rows the
     * maps held in between.
     */
    private int crashAndReign(Node crashed, Node reader, int rows) {
        try {
            kill(crashed);
            waitFor(() -> reader.hz.getCluster().getMembers().size() == live.size()
                    && reader.hz.getMap(TYPE).size() < rows);
            int held = reader.hz.getMap(TYPE).size();
            settle();
            waitFor(reader.store::readable);
            return held;
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * A Get whose row a loss of partitions takes after the Get's check is refused, not answered NOT_FOUND
     * (stratum#110 review, item 3). With no backup, the crash lands as the sequencer's Get holds the row's lock,
     * between its check and its read.
     */
    @Test
    @Timeout(300)
    void aGetWhoseRowIsLostAfterItsCheckIsRefused() throws Exception {
        backups = 0;
        List<Node> nodes = startAll();
        Node seq = settle();
        Map<String, Long> acked = new LinkedHashMap<>();
        for (int i = 0; i < 40; i++) {
            acked.put("r" + i, write(seq.store, put(cert("r" + i, i + 1))));
        }
        waitFor(() -> balanced(seq));
        Node crashed = nodes.stream().filter(n -> n != seq).findFirst().orElseThrow();
        java.util.UUID owner = crashed.hz.getCluster().getLocalMember().getUuid();
        String gone = acked.keySet().stream()
                .filter(k -> seq.hz.getPartitionService().getPartition(k).getOwner().getUuid().equals(owner))
                .findFirst().orElseThrow();
        String ns = cert("a", 1).getNamespace();
        Thread[] crashedOn = new Thread[1];
        seq.onLock.set(() -> {
            crashedOn[0] = Thread.currentThread();
            kill(crashed);
            try {
                waitFor(() -> seq.hz.getCluster().getMembers().size() == 2 && seq.hz.getMap(TYPE).get(gone) == null);
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        });
        assertEquals("UNAVAILABLE", answer(() -> "row " + gone + " at revision "
                + seq.store.get(TYPE, StratumRecordTypes.letsEncryptCertKey(gone), ns, "").revision));
        assertEquals(Thread.currentThread(), crashedOn[0], "the crash landed in the Get, on its thread");

        restart(crashed);
        settle();
        assertEveryRowServed(acked, List.of(gone));
    }

    /**
     * A sequencer whose cluster's members are not those of the reign it completed refuses a write and calls for
     * a reign, as its reads are refused, whatever its membership listener has run (stratum#110 review, item 3):
     * otherwise an InsertIfAbsent that reads a row a loss of partitions took would be acked and journalled, and
     * would replace the acked row at the next reign. Hazelcast changes the member list before it runs the
     * listeners, and one JVM cannot hold that window open, so the reign this test completes on the sequencer's
     * journal names another member set.
     */
    @Test
    @Timeout(180)
    void aSequencerWhoseMembersAreNotItsReignsRefusesWritesAndReigns() throws Exception {
        startAll();
        Node seq = settle();
        long a = write(seq.store, put(cert("a", 1)));
        long e = seq.journal.status().epoch();
        seq.journal.reigned(e, java.util.Set.of(java.util.UUID.randomUUID().toString()));
        assertFalse(seq.log.wantsReplay(), "no membership listener has run");
        assertEquals("UNAVAILABLE", answer(() -> "inserted at revision " + write(seq.store, insert(cert("c", 3)))));
        assertTrue(seq.log.wantsReplay(), "a reign follows");
        long b = retrying(seq.store, put(cert("b", 2)));
        assertTrue(seq.journal.status().epoch() > e, "the write after it reigned");
        assertEverywhere(Map.of("a", a, "b", b));
    }

    /**
     * A reign-complete call that names no members is refused and leaves the member's journal as it was
     * (stratum#110 review, item 2): the member does not stand in its own view of the cluster for the reign's.
     */
    @Test
    @Timeout(180)
    void aReignCompleteCallNamingNoMembersIsRefused() throws Exception {
        startAll();
        Node seq = settle();
        Node peer = live.stream().filter(n -> n != seq).findFirst().orElseThrow();
        MemberJournal.Reign before = peer.journal.completed();
        assertTrue(before.epoch() > 0 && peer.store.readable(), "the peer serves under a completed reign");
        ReplicatedJournal.JournalCall call = ReplicatedJournal.JournalCall.reigned(peer.journal.status().epoch(),
                java.util.Set.of());
        call.setHazelcastInstance(peer.hz);
        assertNotNull(call.call().error, "a reign-complete call naming no members");
        assertEquals(before, peer.journal.completed());
        assertTrue(peer.log.ready() && peer.store.readable(), "the refused call leaves the peer as it was");
    }

    /**
     * Each of {@code members} refuses (UNAVAILABLE) a watch of the certs, a watch of the slices and a Get of the
     * first of the {@code missing} rows, which the maps lost; {@code holder} holds the replayed mark.
     */
    private static void assertNoReadServed(List<Map.Entry<Node, String>> members, Node holder,
            Map<String, Long> acked, List<String> missing) {
        String ns = cert("a", 1).getNamespace();
        String gone = missing.get(0);
        List<String> expected = new ArrayList<>();
        List<String> served = new ArrayList<>();
        for (Map.Entry<Node, String> e : members) {
            Node n = e.getKey();
            String member = e.getValue();
            StratumRecordMaps plane = plane(n);
            expected.add(member + ": UNAVAILABLE, UNAVAILABLE, UNAVAILABLE");
            served.add(member + ": " + answer(() -> {
                var w = plane.watchLetsEncryptCertChanges(null,
                        Query.WatchLetsEncryptCertChangesRequest.newBuilder().setNamespace(ns).build());
                int rows = 0;
                for (Iterator<LetsEncryptCert> it = w.snapshot; it.hasNext(); it.next()) {
                    rows++;
                }
                return "a snapshot of " + rows + " of " + acked.size() + " rows at revision " + w.revision;
            }) + ", " + answer(() -> "a slice snapshot at revision " + plane.watchTenantSliceRecordChanges(null,
                    Query.WatchTenantSliceRecordChangesRequest.newBuilder().setTargetTenant(TENANT).build()).revision)
                    + ", " + answer(() -> "lost row " + gone + " at revision " + n.store.get(TYPE,
                    StratumRecordTypes.letsEncryptCertKey(gone), ns, "").revision));
        }
        com.hazelcast.map.IMap<String, Long> meta = holder.hz.getMap(RecordStore.META_MAP);
        assertEquals(expected, served, "the meta map holds the replayed mark " + meta.get(RecordStore.REPLAYED)
                + " and the last revision " + meta.get(RecordStore.LAST_REVISION) + " ("
                + java.util.Collections.max(acked.values()) + " applied)");
    }

    /** Every live member serves a watch snapshot of every acked row, at or above the last, and Gets the lost ones. */
    private void assertEveryRowServed(Map<String, Long> acked, List<String> missing) throws Exception {
        String ns = cert("a", 1).getNamespace();
        long last = java.util.Collections.max(acked.values());
        for (Node n : live) {
            StratumRecordMaps plane = plane(n);
            var w = whenReadable(() -> plane.watchLetsEncryptCertChanges(null,
                    Query.WatchLetsEncryptCertChangesRequest.newBuilder().setNamespace(ns).build()));
            int rows = 0;
            for (Iterator<LetsEncryptCert> it = w.snapshot; it.hasNext(); it.next()) {
                rows++;
            }
            assertEquals(acked.size(), rows, "member " + n.id + " after the reign");
            assertTrue(w.revision >= last, "member " + n.id + ": the snapshot is at " + w.revision);
            for (String k : missing) {
                assertEquals(acked.get(k), n.store.get(TYPE, StratumRecordTypes.letsEncryptCertKey(k), ns, "").revision,
                        "member " + n.id + ", row " + k);
            }
        }
    }

    /** Whether every member of {@code n}'s cluster owns a partition and no migration is under way. */
    private static boolean balanced(Node n) {
        java.util.Set<java.util.UUID> owners = new java.util.HashSet<>();
        for (com.hazelcast.partition.Partition p : n.hz.getPartitionService().getPartitions()) {
            if (p.getOwner() != null) {
                owners.add(p.getOwner().getUuid());
            }
        }
        return owners.size() == n.hz.getCluster().getMembers().size() && n.hz.getPartitionService().isClusterSafe();
    }

    /** What {@code read} served, or the code it was refused with (as a name, for UNAVAILABLE and NOT_FOUND). */
    private static String answer(java.util.function.Supplier<String> read) {
        try {
            return read.get();
        } catch (ProtoException e) {
            if (e.getCode() == ProtoException.UNAVAILABLE) {
                return "UNAVAILABLE";
            }
            if (e.getCode() == ProtoException.NOT_FOUND) {
                return "NOT_FOUND";
            }
            return "code " + e.getCode() + ": " + e.getMessage();
        }
    }

    /**
     * The generated ConfigPushFeed over {@code n}'s generated plane, wired as the generated ServiceManager wires
     * it (no caller, the instance's own tid, the subscription closed with the watch); each watch it opens adds
     * its snapshot's revision to {@code revisions}. The generated ServiceManager builds its feed inline, with no
     * factory a test can call, so this mirrors that wiring (as TenantSliceRecordPushTest does).
     */
    private static ConfigPushFeed feed(Node n, ConfigPushPublisher publisher, List<Long> revisions) {
        StratumRecordMaps plane = plane(n);
        return new ConfigPushFeed(publisher, () -> {
            var src = plane.watchTenantSliceRecordChanges(null,
                    Query.WatchTenantSliceRecordChangesRequest.newBuilder().setTargetTenant(TENANT).build());
            Iterator<Query.TenantSliceRecordWatchChange> changes = src.changes == null ? null : src.changes.get();
            revisions.add(src.revision);
            final class SliceChanges implements Iterator<ConfigPushFeed.Change>, AutoCloseable {
                @Override
                public boolean hasNext() {
                    return changes.hasNext();
                }

                @Override
                public ConfigPushFeed.Change next() {
                    Query.TenantSliceRecordWatchChange c = changes.next();
                    return new ConfigPushFeed.Change(c.getItem(), c.getRevision(),
                            c.getType() == Query.RecordChangeType.RECORD_CHANGE_TYPE_DELETE);
                }

                @Override
                public void close() throws Exception {
                    if (changes instanceof AutoCloseable subscription) {
                        subscription.close();
                    }
                }
            }
            return new ConfigPushFeed.Source(src.snapshot, src.revision, changes == null ? null : new SliceChanges());
        }, Backoff.THREAD_SLEEPER);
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
