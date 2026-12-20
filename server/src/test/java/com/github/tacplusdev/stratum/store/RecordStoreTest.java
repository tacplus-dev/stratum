// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.store;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;

import io.grpc.Context;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NegotiationType;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.MetadataUtils;

import com.github.tacplusdev.stratum.StratumRecordMaps;
import com.github.tacplusdev.stratum.StratumRecordTypes;
import com.github.tacplusdev.stratum.StratumStores;
import com.github.tacplusdev.stratum.model.chassis.collection.CollectionRuntime;
import com.github.tacplusdev.stratum.model.chassis.grpcserver.Authorizer;
import com.github.tacplusdev.stratum.model.chassis.servicemanager.Auth;
import com.github.tacplusdev.stratum.model.chassis.token.TokenWrapper;
import com.github.tacplusdev.stratum.model.s2sm.internal.grpc.servers.vservices.query.RecordMap;
import com.github.tacplusdev.stratum.model.types.vservices.query.RecordMapGrpc;
import com.github.tacplusdev.stratum.model.chassis.servicemanager.Caller;
import com.github.tacplusdev.stratum.hazelcast.MemberNetwork;
import com.github.tacplusdev.stratum.hazelcast.StratumMapConfig;
import com.github.tacplusdev.stratum.model.types.services.letsencrypt.Letsencrypt.CertMagicState;
import com.github.tacplusdev.stratum.model.types.services.letsencrypt.Letsencrypt.LetsEncryptCert;
import com.github.tacplusdev.stratum.model.types.sys.configpush.Configpush;
import com.github.tacplusdev.stratum.model.types.sys.errors.ProtoException;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoAppend;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoChange;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoOp;
import com.github.tacplusdev.stratum.model.types.vservices.query.Query;

/**
 * The record store's write path against a real Hazelcast member and an
 * in-memory redo log with the redo service's rules: the write answers, lock
 * order, apply-after-ack, refusal while the redo is unreachable, replay at start
 * and Watch delivering only acked writes (stratum#2's acceptance).
 */
class RecordStoreTest {

    private static final String TYPE = "letsencrypt.LetsEncryptCert";
    private static final String NS = "/tenants/acme0001";

    private final List<HazelcastInstance> members = new ArrayList<>();
    private final List<RecordStore> stores = new ArrayList<>();
    private final String cluster = "stratum-test-" + UUID.randomUUID();

    private final List<MemberJournal> journals = new ArrayList<>();
    /** The journal the last {@link #clocked} store over a volume writes. */
    private ReplicatedJournal lastLog;

    @AfterEach
    void down() {
        stores.forEach(RecordStore::shutdown);
        members.forEach(HazelcastInstance::shutdown);
        journals.forEach(MemberJournal::close);
    }

    /**
     * The production journal at its smallest: one member (N = W = 1) journalling to {@code volume}.
     * {@code beforeAppend} runs before each line is written, on the journal's own thread.
     */
    private ReplicatedJournal journal(HazelcastInstance hz, java.nio.file.Path volume,
            java.util.function.BiConsumer<java.nio.file.Path, String> beforeAppend) throws java.io.IOException {
        MemberJournal j = MemberJournal.open(volume, "acme0001", 1 << 20, beforeAppend);
        journals.add(j);
        lastLog = new ReplicatedJournal(hz, j, 1, 1, Duration.ofSeconds(5));
        return lastLog;
    }

    /** Writes a journal on {@code volume} as a reign would leave it: a baseline at seq 0, then {@code lines}. */
    private static void journalled(java.nio.file.Path volume, RedoAppend... lines) throws java.io.IOException {
        try (var j = MemberJournal.open(volume, "acme0001", 1 << 20)) {
            j.install(1, 0, List.of());
            for (RedoAppend line : lines) {
                j.append(1, line);
            }
        }
    }

    private HazelcastInstance member() {
        Config cfg = StratumMapConfig.build("acme0001", MemberNetwork.alone(new InetSocketAddress("127.0.0.1", 5701)), 1, null);
        cfg.setClusterName(cluster);
        // Several members on one host, joined directly on loopback: no member port
        // here (TenantMemberAdmissionTest covers that), so no fixed addresses either.
        cfg.getNetworkConfig().getMemberAddressProviderConfig().setEnabled(false);
        cfg.getNetworkConfig().setPort(5801).setPortAutoIncrement(true);
        cfg.getNetworkConfig().getJoin().getTcpIpConfig().addMember("127.0.0.1");
        HazelcastInstance hz = Hazelcast.newHazelcastInstance(cfg);
        members.add(hz);
        return hz;
    }

    private RecordStore store(HazelcastInstance hz, RedoLog redo, Duration ackTimeout) {
        return store(hz, redo, ackTimeout, new EntryLocks());
    }

    private RecordStore store(HazelcastInstance hz, RedoLog redo, Duration ackTimeout, EntryLocks locks) {
        RecordStore s = new RecordStore(hz, new StratumRecordTypes(), redo, ackTimeout, locks);
        stores.add(s);
        return s;
    }

    /** A store whose sequencer work reports the trace_id it runs under to {@code traces}. */
    private RecordStore store(HazelcastInstance hz, RedoLog redo, java.util.function.Consumer<String> traces) {
        RecordStore s = new RecordStore(hz, new StratumRecordTypes(), redo, Duration.ofSeconds(5), new EntryLocks(), traces);
        stores.add(s);
        return s;
    }

    /** A replayed store of one member over {@code redo}. */
    private RecordStore started(RedoLog redo) throws ProtoException {
        RecordStore s = store(member(), redo, Duration.ofSeconds(5));
        s.catchUp();
        return s;
    }

    private static void failAppendAndReplay(RecordStore store, java.nio.file.Path volume) throws Exception {
        var journal = volume.resolve(LocalRedoLog.JOURNAL);
        var moved = java.nio.file.Files.move(journal, volume.resolve("displaced"));
        assertEquals(ProtoException.UNAVAILABLE, code(() -> write(store, insert(cert("b", 2)))));
        java.nio.file.Files.move(moved, journal);
        store.catchUp();
    }

    @Test
    void watchMustRelistEvenAtLastReservedRevision(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var first = started(new LocalRedoLog(volume));
        long reserved = write(first, insert(cert("a", 1))) + RecordStore.REVISION_FLOOR_STEP;
        first.shutdown();
        members.get(0).shutdown();

        var recovered = started(new LocalRedoLog(volume));
        assertEquals(ProtoException.OUT_OF_RANGE, code(() -> recovered.watchRevision(TYPE, reserved, () -> 0)));
        long fresh = recovered.watchRevision(TYPE, 0, () -> 0);
        assertTrue(fresh > reserved);
        assertEquals(fresh, recovered.watchRevision(TYPE, fresh, () -> 0));

        // Replay the same durable content after a failed append. A warm
        // catch-up must not issue a cursor a cold restart could then reuse.
        failAppendAndReplay(recovered, volume);
        long warm = recovered.watchRevision(TYPE, 0, () -> 0);
        recovered.shutdown();
        members.get(1).shutdown();

        var cold = started(new LocalRedoLog(volume));
        assertEquals(warm, cold.watchRevision(TYPE, warm, () -> 0));
        assertTrue(write(cold, put(cert("a", 2))) > warm);
        assertEquals(fresh, warm);
    }

    @Test
    void warmRecoveryMarkerMustExpireWhenMemoryRowsCanDisappear(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path volume) throws Exception {
        var first = started(new LocalRedoLog(volume));
        long revision = write(first, insert(cert("a", 1)));
        failAppendAndReplay(first, volume);
        long warm = first.watchRevision(TYPE, 0, () -> 0);
        assertTrue(warm >= revision);
        first.shutdown();
        members.get(0).shutdown();

        // Warm snapshots can include unlogged rows. After losing the maps,
        // even an unchanged journal cannot prove that snapshot still holds.
        var cold = started(new LocalRedoLog(volume));
        assertEquals(ProtoException.OUT_OF_RANGE, code(() -> cold.watchRevision(TYPE, warm, () -> 0)));
        assertTrue(cold.watchRevision(TYPE, 0, () -> 0) > warm);
    }

    @Test
    void acknowledgedApplySurvivesLocalRestart(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume) throws Exception {
        RecordStore first = started(new LocalRedoLog(volume));
        Query.RecordApplyResponse ack = first.apply(ops(insert(cert("a", 1)), insert(cert("b", 2))));
        long rev = ack.getResults(0).getRevision();
        write(first, delete("b"));
        first.shutdown();
        members.get(0).shutdown();

        RecordStore next = started(new LocalRedoLog(volume));
        assertEquals(cert("a", 1), rows(next).get("a"));
        assertNull(rows(next).get("b"));
        assertEquals(rev, next.get(TYPE, StratumRecordTypes.letsEncryptCertKey("a"), NS, "").revision);
        assertEquals(ProtoException.ALREADY_EXISTS, code(() -> write(next, insert(cert("a", 3)))));
        assertTrue(write(next, replace(cert("a", 4), rev)) > ack.getResults(1).getRevision());
    }

    @Test
    void evictedRowsKeepTheirRevisionsAndWriteConditions(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        RecordStore s = started(new LocalRedoLog(volume));
        long initial = write(s, insert(cert("a", 1)));
        var key = StratumRecordTypes.letsEncryptCertKey("a");
        assertTrue(rows(s).evict("a"));
        assertEquals(1, s.rowCount(), "eviction is not deletion");
        assertEquals(ProtoException.NOT_FOUND, code(() -> s.get(TYPE, key, "/tenants/other001", "")));
        RecordStore.Stored cold = s.get(TYPE, key, NS, "");
        assertEquals(initial, cold.revision);
        assertEquals(cert("a", 1), cold.row);
        assertEquals(cold.row, rows(s).get("a"), "a point read fills the cache");
        assertTrue(rows(s).evict("a"));
        assertEquals(ProtoException.ALREADY_EXISTS, code(() -> write(s, insert(cert("a", 2)))));
        rows(s).evict("a");
        long replaced = write(s, replace(cert("a", 2), initial));
        assertTrue(rows(s).evict("a"));
        assertEquals(ProtoException.ABORTED, code(() -> write(s, replace(cert("a", 3), initial))));
        assertEquals(1, s.rowCount());
        assertEquals(replaced, s.get(TYPE, key, NS, "").revision);
        assertEquals(cert("a", 2), s.get(TYPE, key, NS, "").row);
        assertTrue(rows(s).evict("a"));
        write(s, delete("a"));
        assertEquals(0, s.rowCount());
        rows(s).set("a", cert("a", 1));
        assertEquals(ProtoException.NOT_FOUND, code(() -> s.get(TYPE, key, NS, "")));
        assertNull(rows(s).get("a"), "a stale cache row cannot outlive its durable deletion");
        s.shutdown();
        members.get(0).shutdown();

        RecordStore next = started(new LocalRedoLog(volume));
        assertEquals(ProtoException.NOT_FOUND, code(() -> next.get(TYPE, key, NS, "")));
    }

    @Test
    void failedIndexPublicationRequiresReplay(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        RecordStore s = started(new LocalRedoLog(volume));
        var blocker = java.nio.file.Files.createFile(volume.resolve("index"));
        var key = StratumRecordTypes.letsEncryptCertKey("a");
        assertEquals(ProtoException.UNAVAILABLE, code(() -> s.apply(ops(insert(cert("a", 1)), insert(cert("b", 2))))));
        assertFalse(s.readable());
        assertNull(rows(s).get("a"));
        assertEquals(ProtoException.UNAVAILABLE, code(() -> s.get(TYPE, key, NS, "")));
        java.nio.file.Files.delete(blocker);
        s.catchUp();
        assertEquals(2, s.nextSeq(), "the forced two-row Apply was recovered once");
        assertEquals(2, s.rowCount());
        assertTrue(rows(s).evict("a"));
        assertEquals(cert("a", 1), s.get(TYPE, key, NS, "").row);
        assertEquals(ProtoException.ALREADY_EXISTS, code(() -> write(s, insert(cert("a", 1)))));
    }

    @Test
    void staleCacheCannotSupersedeAnIndexedRevision(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        RecordStore s = started(new LocalRedoLog(volume));
        long first = write(s, insert(cert("a", 1)));
        long current = write(s, replace(cert("a", 2), first));
        var key = StratumRecordTypes.letsEncryptCertKey("a");
        rows(s).set("a", cert("a", 1));
        assertEquals(cert("a", 2), s.get(TYPE, key, NS, "").row);
        assertEquals(current, s.get(TYPE, key, NS, "").revision);
    }

    @Test
    @Timeout(30)
    void priorDeletionWithoutStampRemainsUnknownUntilWrittenAgain(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var types = new StratumRecordTypes();
        var base = types.byName(TYPE);
        var flagged = new RecordType(TYPE, base.durability(), LetsEncryptCert.parser(),
                base::keyOf, base::namespaceOf, row -> ((LetsEncryptCert) row).getExpiresAt() > 0);
        var old = cert("old", 987654);
        var key = flagged.keyOf(old);
        try (var journal = new LocalRedoLog(volume)) {
            journal.replay("", ignored -> {});
            journal.append(RedoAppend.newBuilder().setSeq(1).setDurability(flagged.durability())
                    .addChanges(putChange(old, 1)).build()).join();
        }
        var now = new java.util.concurrent.atomic.AtomicLong(4000);
        var log = new LocalRedoLog(volume);
        var s = new RecordStore(member(), types, log, Duration.ofSeconds(5), new EntryLocks(), t -> {}, now::get,
                now::get, RecordStore.DEFAULT_CLOCK_MAX_FORWARD, RecordStore.DEFAULT_CLOCK_CATCH_UP_PERCENT);
        stores.add(s);
        s.catchUp();
        assertEquals(0, s.get(TYPE, key, NS, "").deletedAtMs);
        var edit = WriteOp.put(flagged, cert("old", 1), flagged.durability());
        s.write(edit, "");
        assertEquals(4000, s.get(TYPE, key, NS, "").deletedAtMs,
                "the edit is the row's last write, which spec.proto measures the grace from");
        s.write(WriteOp.put(flagged, cert("old", 0), flagged.durability()), "");
        now.set(5000);
        s.write(edit, "");
        assertEquals(5000, s.get(TYPE, key, NS, "").deletedAtMs);
    }

    @Test
    @Timeout(30)
    void deletionTimeSurvivesRetryEvictionAndRestart(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        // The standalone fixture has no flagged type. Model a flag on its test value.
        var types = new StratumRecordTypes();
        var base = types.byName(TYPE);
        var flagged = new RecordType(TYPE, base.durability(), LetsEncryptCert.parser(),
                base::keyOf, base::namespaceOf, row -> ((LetsEncryptCert) row).getExpiresAt() > 0);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var log = new LocalRedoLog(volume);
        var s = new RecordStore(member(), types, log, Duration.ofSeconds(5), new EntryLocks(), t -> {}, now::get,
                now::get, RecordStore.DEFAULT_CLOCK_MAX_FORWARD, RecordStore.DEFAULT_CLOCK_CATCH_UP_PERCENT);
        stores.add(s);
        s.catchUp();
        var marked = cert("a", 999999);
        var key = flagged.keyOf(marked);
        var put = WriteOp.put(flagged, marked, flagged.durability());
        now.set(0);
        assertEquals(ProtoException.UNAVAILABLE, code(() -> s.write(put, "")));
        assertEquals(1, s.nextSeq(), "invalid clock must not allocate a log sequence");
        now.set(1000);
        // The journal accepts the first flagged write but publishing the index
        // fails. The retry is a later write: spec.proto measures the grace from the
        // delete write's (spec.store_epoch), the row's last write, so it restamps.
        var blocker = java.nio.file.Files.createFile(volume.resolve("index"));
        assertEquals(ProtoException.UNAVAILABLE, code(() -> s.write(put, "")));
        java.nio.file.Files.delete(blocker);
        now.set(2000);
        s.write(put, "");
        assertEquals(2000, s.get(TYPE, key, NS, "").deletedAtMs);
        assertTrue(rows(s).evict("a"));
        assertEquals(2000, s.get(TYPE, key, NS, "").deletedAtMs, "the stamp survives eviction");
        now.set(2500);
        s.write(WriteOp.put(flagged, cert("a", 1), flagged.durability()), "");
        assertEquals(2500, s.get(TYPE, key, NS, "").deletedAtMs, "a rewrite while deleted restamps");
        s.shutdown();
        members.get(0).shutdown();

        var reopened = new LocalRedoLog(volume);
        var next = new RecordStore(member(), types, reopened, Duration.ofSeconds(5), new EntryLocks(), t -> {}, now::get,
                now::get, RecordStore.DEFAULT_CLOCK_MAX_FORWARD, RecordStore.DEFAULT_CLOCK_CATCH_UP_PERCENT);
        stores.add(next);
        next.catchUp();
        assertEquals(2500, next.get(TYPE, key, NS, "").deletedAtMs, "the stamp survives a restart");
        now.set(2700);
        next.write(put, "");
        assertEquals(2700, next.get(TYPE, key, NS, "").deletedAtMs);
        next.write(WriteOp.put(flagged, cert("a", 0), flagged.durability()), "");
        assertEquals(0, next.get(TYPE, key, NS, "").deletedAtMs);
        now.set(3000);
        next.write(put, "");
        assertEquals(3000, next.get(TYPE, key, NS, "").deletedAtMs);
    }


    // Synthetic only: the standalone model has no soft-delete field, so the flag is
    // modelled on expires_at. A null grace leaves expiry off, as generated types do.
    private static RecordTypes flaggedTypes(Duration grace) {
        var base = new StratumRecordTypes().byName(TYPE);
        var type = new RecordType(TYPE, base.durability(), LetsEncryptCert.parser(),
                base::keyOf, base::namespaceOf, row -> ((LetsEncryptCert) row).getExpiresAt() > 0, grace);
        return new RecordTypes() {
            public List<RecordType> all() { return List.of(type); }
            public RecordType byName(String name) { return TYPE.equals(name) ? type : null; }
            public WriteOp decode(Query.RecordOp op) {
                WriteOp decoded = new StratumRecordTypes().decode(op);
                assertEquals(WriteOp.Kind.PUT, decoded.kind);
                return WriteOp.put(type, decoded.item, decoded.durability);
            }
        };
    }

    /**
     * spec.proto measures deleted_max_age_seconds from the delete write's (spec.store_epoch), the row's last
     * write: a row written again while it is soft-deleted keeps its full grace from that write, through a
     * restart, and is hidden and purged only then.
     */
    @Test
    @Timeout(30)
    void aRowWrittenAgainWhileDeletedExpiresFromItsLastWrite(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var s = clocked(types, volume, now);
        var key = type.keyOf(cert("a", 1));
        put(s, type, cert("a", 1));
        now.set(1400);
        put(s, type, cert("a", 2));
        now.set(1500);
        assertEquals(1400, s.get(TYPE, key, NS, "").deletedAtMs, "not hidden at its first flagged write's deadline");
        assertEquals(0, s.purgeExpired(), "nor purged");
        now.set(1899);
        assertEquals(1400, s.get(TYPE, key, NS, "").deletedAtMs, "kept up to its last write's deadline");
        restart();

        // The restart starts at the journal's floor, below 1900; real time catches it up.
        var next = clocked(types, volume, now);
        assertEquals(1400, next.get(TYPE, key, NS, "").deletedAtMs, "the journal keeps the last write's stamp");
        assertEquals(0, next.purgeExpired());
        now.addAndGet(1000);
        assertEquals(ProtoException.NOT_FOUND, code(() -> next.get(TYPE, key, NS, "")));
        assertEquals(1, next.purgeExpired());
    }

    /**
     * The largest grace code generation accepts (RecordDiscovery: 9223372036854775 s, the most that is still
     * milliseconds) puts a deletion's deadline past the long range for any real stamp. The store saturates it at
     * Long.MAX_VALUE, which no store time reaches: the row is never hidden, purged or withheld from a watch, rather
     * than hidden at once by a deadline that wrapped negative.
     */
    @Test
    @Timeout(30)
    void theLargestAcceptedGraceNeverExpiresARow(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var types = flaggedTypes(Duration.ofSeconds(9223372036854775L));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var s = clocked(types, volume, now);
        var key = type.keyOf(cert("a", 1));
        Iterator<ChangeFeed.Change> changes = s.feed().watch(TYPE, null);
        try {
            long a = put(s, type, cert("a", 1));
            var deletion = changes.next();
            assertEquals(a, deletion.revision);
            assertEquals(Long.MAX_VALUE, deletion.deadlineMs, "saturated, not wrapped");
            now.set(1_000_000);
            assertEquals(1000, s.get(TYPE, key, NS, "").deletedAtMs);
            assertTrue(s.feed().deliverable(TYPE, a));
            assertFalse(s.feed().resumeMustRelist(TYPE, a));
            assertEquals(0, s.purgeExpired());
            assertEquals(1000, s.get(TYPE, key, NS, "").deletedAtMs);
        } finally {
            ((AutoCloseable) changes).close();
        }
    }

    /** The generated watch's check: only a type with a grace needs one, and a type the store lacks is refused. */
    @Test
    @Timeout(30)
    void onlyATypeWithAGraceGetsAPerDeliveryCheck(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var graced = clocked(flaggedTypes(Duration.ofMillis(500)), volume, now);
        assertTrue(graced.deliverable(TYPE, (Long r) -> r) != null);
        assertThrows(IllegalArgumentException.class, () -> graced.deliverable("no.Such", (Long r) -> r),
                "never left unchecked");
        assertTrue(graced.itemDeliverable(TYPE, 0) != null);
        assertThrows(IllegalArgumentException.class, () -> graced.itemDeliverable("no.Such", 0),
                "never left unchecked");
        restart();
        var plain = clocked(flaggedTypes(null), volume, now);
        assertNull(plain.deliverable(TYPE, (Long r) -> r), "no change of a type with no grace carries a deadline");
        assertNull(plain.itemDeliverable(TYPE, 0), "no row of a type with no grace expires");
    }

    /**
     * The generated watch holds a snapshot item until the watcher's transport takes it, and asks the plane's
     * {@code WatchSource.itemDeliverable} right before it sends it (tacplus#1321). An item whose row's deadline
     * the store's time has reached is never sent: the item's own soft deletion, and the soft deletion of a row the
     * snapshot read live, before its purge and after it. Every other item still is, and a clock that cannot tell
     * rejects every item whose row can expire.
     */
    @Test
    @Timeout(30)
    void aSnapshotItemIsNeverDeliveredPastItsRowsDeadline(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var s = clocked(types, volume, now);
        var registry = new java.util.HashMap<String, StratumRecordMaps.Handle>();
        var plane = new StratumRecordMaps(() -> new StratumStores(s.hazelcast()), () -> s, () -> registry);
        put(s, type, cert("x", 0));
        put(s, type, cert("a", 1));
        long bLive = put(s, type, cert("b", 0));
        waitFor(() -> s.feed().lastRevision(TYPE) == bLive);
        var source = plane.watchLetsEncryptCertChanges(null,
                Query.WatchLetsEncryptCertChangesRequest.newBuilder().setNamespace(NS).build());
        var items = new java.util.HashMap<String, LetsEncryptCert>();
        source.snapshot.forEachRemaining(i -> items.put(i.getCertSetId(), i));
        assertEquals(java.util.Set.of("x", "a", "b"), items.keySet());
        for (var i : items.values()) {
            assertTrue(source.itemDeliverable.test(i), "within the grace every item is delivered: " + i);
        }

        now.set(1200);
        long bDeleted = put(s, type, cert("b", 1));
        waitFor(() -> s.feed().lastRevision(TYPE) == bDeleted);
        assertTrue(source.itemDeliverable.test(items.get("b")), "b's deletion after the snapshot, within its grace");
        now.set(-1);
        assertFalse(source.itemDeliverable.test(items.get("a")), "a clock that cannot tell rejects it");
        assertFalse(source.itemDeliverable.test(items.get("b")), "a clock that cannot tell rejects it");
        assertTrue(source.itemDeliverable.test(items.get("x")), "and asks no clock for a row that cannot expire");

        now.set(1500);
        assertFalse(source.itemDeliverable.test(items.get("a")), "the item's own deadline");
        assertTrue(source.itemDeliverable.test(items.get("b")));
        assertTrue(source.itemDeliverable.test(items.get("x")));

        now.set(1700);
        assertFalse(source.itemDeliverable.test(items.get("b")),
                "the live bytes the snapshot read of a row whose later deletion has expired");
        // A purge removes the row and its stamp at once, and its change reaches this member's feed later, through
        // the topic. Holding the feed's monitor keeps it out (ChangeFeed.deliver takes it) while the items are
        // asked, so that window is not left to timing.
        synchronized (s.feed()) {
            assertEquals(2, s.purgeExpired());
            assertFalse(source.itemDeliverable.test(items.get("a")), "purged, before the feed holds the purge");
            assertFalse(source.itemDeliverable.test(items.get("b")), "purged, before the feed holds the purge");
            put(s, type, cert("a", 0));
            assertFalse(source.itemDeliverable.test(items.get("a")),
                    "the purged row's bytes, while a new row holds its key and the feed holds neither change");
        }
        long later = put(s, type, cert("z", 0));
        waitFor(() -> s.feed().lastRevision(TYPE) == later);
        assertFalse(source.itemDeliverable.test(items.get("a")), "the purged row's bytes, once the feed holds it");
        assertFalse(source.itemDeliverable.test(items.get("b")), "after its purge");
        assertTrue(source.itemDeliverable.test(items.get("x")));
    }

    /**
     * The query handle's {@code Watch<T>}, a snapshot of the handle's matches and no changes, asks the same check
     * of each item right before it is sent (tacplus#1321): against the item's own deadline, and against a change
     * of its row after the feed revision read before its scan.
     */
    @Test
    @Timeout(30)
    void aQueryHandleWatchItemIsNeverDeliveredPastItsRowsDeadline(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path volume) throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var s = clocked(types, volume, now);
        var registry = new java.util.HashMap<String, StratumRecordMaps.Handle>();
        var plane = new StratumRecordMaps(() -> new StratumStores(s.hazelcast()), () -> s, () -> registry);
        put(s, type, cert("x", 0));
        put(s, type, cert("a", 1));
        long bLive = put(s, type, cert("b", 0));
        waitFor(() -> s.feed().lastRevision(TYPE) == bLive);
        var caller = new Caller("{\"namespace\":\"" + NS + "\"}", "");
        var handle = plane.createLetsEncryptCertQuery(caller,
                Query.OpenLetsEncryptCertQueryRequest.newBuilder().setIncludeDeleted(true).build());
        var source = plane.watchLetsEncryptCert(caller, handle);
        var items = new java.util.HashMap<String, LetsEncryptCert>();
        source.snapshot.forEachRemaining(i -> items.put(i.getCertSetId(), i));
        assertEquals(java.util.Set.of("x", "a", "b"), items.keySet());
        for (var i : items.values()) {
            assertTrue(source.itemDeliverable.test(i), "within the grace every item is delivered: " + i);
        }

        now.set(1200);
        long bDeleted = put(s, type, cert("b", 1));
        waitFor(() -> s.feed().lastRevision(TYPE) == bDeleted);
        assertTrue(source.itemDeliverable.test(items.get("b")), "b's deletion after the snapshot, within its grace");
        now.set(1500);
        assertFalse(source.itemDeliverable.test(items.get("a")), "the item's own deadline");
        assertTrue(source.itemDeliverable.test(items.get("x")));
        now.set(1700);
        assertFalse(source.itemDeliverable.test(items.get("b")),
                "the live bytes the snapshot read of a row whose later deletion has expired");
        assertTrue(source.itemDeliverable.test(items.get("x")));
    }

    @Test
    void aDeadlinePastTheLongRangeSaturates() {
        var type = flaggedTypes(Duration.ofMillis(Long.MAX_VALUE - 10)).byName(TYPE);
        assertEquals(Long.MAX_VALUE, type.deletionDeadline(cert("a", 1), 10), "exactly Long.MAX_VALUE");
        assertEquals(Long.MAX_VALUE, type.deletionDeadline(cert("a", 1), 1000), "past it: saturated, not negative");
        assertEquals(0, type.deletionDeadline(cert("a", 0), 1000), "not flagged: never expires");
        assertEquals(1500, flaggedTypes(Duration.ofMillis(500)).byName(TYPE).deletionDeadline(cert("a", 1), 1000));
    }

    /**
     * A replayed store over a one-member journal on {@code volume} whose wall clock the test controls; its
     * monotonic clock follows it.
     */
    private RecordStore clocked(RecordTypes types, java.nio.file.Path volume, java.util.concurrent.atomic.AtomicLong now)
            throws Exception {
        return clocked(types, volume, now, now);
    }

    private RecordStore clocked(RecordTypes types, java.nio.file.Path volume, java.util.concurrent.atomic.AtomicLong now,
                                java.util.concurrent.atomic.AtomicLong mono) throws Exception {
        return clocked(types, volume, (dir, tail) -> { }, now, mono);
    }

    private RecordStore clocked(RecordTypes types, java.nio.file.Path volume,
                                java.util.function.BiConsumer<java.nio.file.Path, String> beforeAppend,
                                java.util.concurrent.atomic.AtomicLong now, java.util.concurrent.atomic.AtomicLong mono)
            throws Exception {
        return clocked(types, volume, beforeAppend, now::get, mono, RecordStore.DEFAULT_CLOCK_MAX_FORWARD,
                RecordStore.DEFAULT_CLOCK_CATCH_UP_PERCENT);
    }

    private RecordStore clocked(RecordTypes types, java.nio.file.Path volume, java.util.function.LongSupplier now,
                                java.util.concurrent.atomic.AtomicLong mono, Duration maxForward, int catchUpPercent)
            throws Exception {
        return clocked(types, volume, (dir, tail) -> { }, now, mono, maxForward, catchUpPercent);
    }

    /** A replayed store over a one-member journal on {@code volume}, every clock setting the test's. */
    private RecordStore clocked(RecordTypes types, java.nio.file.Path volume,
                                java.util.function.BiConsumer<java.nio.file.Path, String> beforeAppend,
                                java.util.function.LongSupplier now, java.util.concurrent.atomic.AtomicLong mono,
                                Duration maxForward, int catchUpPercent) throws Exception {
        var hz = member();
        var s = new RecordStore(hz, types, journal(hz, volume, beforeAppend), Duration.ofSeconds(5), new EntryLocks(),
                t -> {}, now, mono::get, maxForward, catchUpPercent);
        stores.add(s);
        long generation = s.feed().generation();
        s.catchUp();
        // Every reign resets every watch, through the change topic: a watch opened before that reset
        // arrives would be ended by the start itself.
        waitFor(() -> s.feed().generation() > generation);
        return s;
    }

    /** A replayed store over the dormant disk tier ({@link LocalRedoLog}), for its own tests. */

    private RecordStore clocked(RecordTypes types, LocalRedoLog log, java.util.concurrent.atomic.AtomicLong now,
                                java.util.concurrent.atomic.AtomicLong mono) throws Exception {
        return clocked(types, log, now::get, mono, RecordStore.DEFAULT_CLOCK_MAX_FORWARD,
                RecordStore.DEFAULT_CLOCK_CATCH_UP_PERCENT);
    }

    /** A replayed store whose wall clock, monotonic clock, forward bound and catch-up rate the test controls. */
    private RecordStore clocked(RecordTypes types, LocalRedoLog log, java.util.function.LongSupplier now,
                                java.util.concurrent.atomic.AtomicLong mono, Duration maxForward, int catchUpPercent)
            throws Exception {
        var s = new RecordStore(member(), types, log, Duration.ofSeconds(5), new EntryLocks(),
                t -> {}, now, mono::get, maxForward, catchUpPercent);
        stores.add(s);
        s.catchUp();
        return s;
    }

    private static java.util.Set<LetsEncryptCert> scanAll(RecordStore s) {
        java.util.Set<LetsEncryptCert> seen = new java.util.HashSet<>();
        s.scan(TYPE, LetsEncryptCert.class, row -> true, seen::add);
        return seen;
    }

    private static long put(RecordStore s, RecordType type, LetsEncryptCert row) {
        return s.write(WriteOp.put(type, row, type.durability()), "").getRevision();
    }

    /** A shutdown of the last store, which appends nothing, so it leaves the journal as a crash would. */
    private void restart() {
        stores.get(stores.size() - 1).shutdown();
        members.get(members.size() - 1).shutdown();
        journals.forEach(MemberJournal::close);
    }

    @Test
    void getHidesADeletionPastItsGrace(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume) throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var s = clocked(types, volume, now);
        var key = type.keyOf(cert("a", 1));
        s.write(WriteOp.put(type, cert("a", 1), type.durability()), "");
        s.write(WriteOp.put(type, cert("live", 0), type.durability()), "");
        now.set(1499);
        assertEquals(1000, s.get(TYPE, key, NS, "").deletedAtMs);
        assertEquals(1000, s.get(TYPE, key, "", "").deletedAtMs);
        now.set(1500);
        assertEquals(ProtoException.NOT_FOUND, code(() -> s.get(TYPE, key, NS, "")));
        assertEquals(ProtoException.NOT_FOUND, code(() -> s.get(TYPE, key, "", "")), "fleet-wide reads too");
        now.set(1_000_000);
        assertEquals(0, s.get(TYPE, type.keyOf(cert("live", 0)), NS, "").deletedAtMs, "an unflagged row never expires");
        restart();

        // The deadline comes from the journalled stamp, not from this store's lifetime.
        now.set(1500);
        var next = clocked(types, volume, now);
        assertEquals(ProtoException.NOT_FOUND, code(() -> next.get(TYPE, key, NS, "")));
    }

    @Test
    void getKeepsADeletionWithoutGraceOrStamp(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var plain = flaggedTypes(null).byName(TYPE);
        var old = cert("old", 1);
        journalled(volume, RedoAppend.newBuilder().setSeq(1).setDurability(plain.durability())
                .addChanges(putChange(old, 1)).build());
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var s = clocked(flaggedTypes(null), volume, now);
        s.write(WriteOp.put(plain, cert("a", 1), plain.durability()), "");
        now.set(1_000_000);
        assertEquals(1000, s.get(TYPE, plain.keyOf(cert("a", 1)), NS, "").deletedAtMs, "no grace, no expiry");
        restart();

        var graced = clocked(flaggedTypes(Duration.ofMillis(500)), volume, now);
        assertEquals(0, graced.get(TYPE, plain.keyOf(old), NS, "").deletedAtMs,
                "an unstamped deletion is unknown, never expired");
        // The restart starts at the journal's floor, 1000; real time catches it up.
        now.addAndGet(500);
        assertEquals(ProtoException.NOT_FOUND, code(() -> graced.get(TYPE, plain.keyOf(cert("a", 1)), NS, "")),
                "the stamp written without grace expires once grace is added");
    }

    @Test
    void aClockSteppedBackUsesTheFloor(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume) throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var s = clocked(types, volume, now);
        var a = type.keyOf(cert("a", 1));
        var b = type.keyOf(cert("b", 1));
        s.write(WriteOp.put(type, cert("a", 1), type.durability()), "");
        now.set(1200);
        assertEquals(1000, s.get(TYPE, a, NS, "").deletedAtMs);
        now.set(1100);
        assertEquals(1000, s.get(TYPE, a, NS, "").deletedAtMs, "a clock behind the floor still answers");
        s.write(WriteOp.put(type, cert("b", 1), type.durability()), "");
        assertEquals(1200, s.get(TYPE, b, NS, "").deletedAtMs, "the stamp is the floor, so grace is not shortened");
        now.set(1499);
        assertEquals(1000, s.get(TYPE, a, NS, "").deletedAtMs);
        now.set(1500);
        assertEquals(ProtoException.NOT_FOUND, code(() -> s.get(TYPE, a, NS, "")));
        now.set(1400);
        assertEquals(ProtoException.NOT_FOUND, code(() -> s.get(TYPE, a, NS, "")), "a hidden row stays hidden");
        assertEquals(1200, s.get(TYPE, b, NS, "").deletedAtMs);
        now.set(1700);
        assertEquals(ProtoException.NOT_FOUND, code(() -> s.get(TYPE, b, NS, "")));
    }

    @Test
    void aStampDuringAForwardJumpRaisesTheFloor(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var s = clocked(types, volume, now);
        var a = type.keyOf(cert("a", 1));
        var b = type.keyOf(cert("b", 1));
        now.set(10_000);
        s.write(WriteOp.put(type, cert("a", 1), type.durability()), "");
        now.set(2000);
        assertEquals(10_000, s.get(TYPE, a, NS, "").deletedAtMs, "the corrected clock still answers");
        s.write(WriteOp.put(type, cert("b", 1), type.durability()), "");
        assertEquals(10_000, s.get(TYPE, b, NS, "").deletedAtMs, "the jump's stamp raised the floor");
        now.set(10_499);
        assertEquals(10_000, s.get(TYPE, a, NS, "").deletedAtMs);
        now.set(10_500);
        assertEquals(ProtoException.NOT_FOUND, code(() -> s.get(TYPE, a, NS, "")));
        assertEquals(ProtoException.NOT_FOUND, code(() -> s.get(TYPE, b, NS, "")));
        now.set(2000);
        assertEquals(ProtoException.NOT_FOUND, code(() -> s.get(TYPE, a, NS, "")), "a hidden row stays hidden");
    }

    @Test
    void getRefusesOnlyAClockWithoutAReading(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var s = clocked(types, volume, now);
        var key = type.keyOf(cert("a", 1));
        s.write(WriteOp.put(type, cert("a", 1), type.durability()), "");
        restart();

        // After a restart the journal's floor (the stamping write's time) holds a
        // clock behind the stamp at the stamp, which is inside the grace.
        now.set(900);
        var next = clocked(types, volume, now);
        assertEquals(1000, next.get(TYPE, key, NS, "").deletedAtMs, "behind the stamp is not past the grace");
        now.set(0);
        assertEquals(ProtoException.NOT_FOUND, code(() -> next.get(TYPE, key, "/tenants/other0001", "")),
                "another namespace learns nothing from the clock");
        assertEquals(ProtoException.UNAVAILABLE, code(() -> next.get(TYPE, key, NS, "")), "no clock");
        now.set(-1);
        assertEquals(ProtoException.UNAVAILABLE, code(() -> next.get(TYPE, key, NS, "")), "a negative clock");
    }

    // The index is derived: every replay recreates it from the journal, so a
    // document written before _deleted_at_ms existed is never decoded.
    @Test
    void anIndexDocumentWithoutTheStampIsNeverRead(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var a = cert("a", 1);
        var ghost = cert("ghost", 1);
        try (var dir = org.apache.lucene.store.FSDirectory.open(volume.resolve("index").resolve(TYPE));
             var writer = new org.apache.lucene.index.IndexWriter(dir, new org.apache.lucene.index.IndexWriterConfig())) {
            for (var row : List.of(a, ghost)) {
                var doc = new org.apache.lucene.document.Document();
                doc.add(new org.apache.lucene.document.StringField("_key", EntryId.mapKey(type.keyOf(row)),
                        org.apache.lucene.document.Field.Store.YES));
                doc.add(new org.apache.lucene.document.StoredField("_revision", 7L));
                doc.add(new org.apache.lucene.document.StoredField("_proto", row.toByteArray()));
                writer.addDocument(doc);
            }
            writer.commit();
        }
        try (var journal = new LocalRedoLog(volume)) {
            journal.replay("", ignored -> {});
            journal.append(RedoAppend.newBuilder().setSeq(1).setDurability(type.durability())
                    .addChanges(putChange(a, 1).toBuilder().setDeletedAtMs(1000)).build()).join();
        }
        var now = new java.util.concurrent.atomic.AtomicLong(1200);
        var s = clocked(types, new LocalRedoLog(volume), now, now);
        var stored = s.get(TYPE, type.keyOf(a), NS, "");
        assertEquals(1, stored.revision);
        assertEquals(1000, stored.deletedAtMs);
        assertEquals(ProtoException.NOT_FOUND, code(() -> s.get(TYPE, type.keyOf(ghost), NS, "")));
        assertEquals(1, s.rowCount());
        now.set(1500);
        assertEquals(ProtoException.NOT_FOUND, code(() -> s.get(TYPE, type.keyOf(a), NS, "")));
    }

    // -----------------------------------------------------------------------
    // Expiry (stratum#89, D5): List, Watch, writes and the durable clock floor
    // -----------------------------------------------------------------------

    @Test
    @Timeout(30)
    void listAndWatchSnapshotsHideADeletionPastItsGrace(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var s = clocked(types, volume, now);
        put(s, type, cert("a", 1));
        put(s, type, cert("b", 0));
        now.set(1200);
        put(s, type, cert("c", 1));
        put(s, type, cert("d", 0));
        var registry = new java.util.HashMap<String, StratumRecordMaps.Handle>();
        var plane = new StratumRecordMaps(() -> new StratumStores(s.hazelcast()), () -> s, () -> registry);
        var caller = new Caller("{\"namespace\":\"" + NS + "\",\"sub\":\"owner\"}", "");
        var handle = plane.createLetsEncryptCertQuery(caller, Query.OpenLetsEncryptCertQueryRequest.getDefaultInstance());
        var pull = Query.PullLetsEncryptCertRequest.newBuilder().setQueryId(handle.getQueryId()).build();

        now.set(1499);
        assertEquals(java.util.Set.of(cert("a", 1), cert("b", 0), cert("c", 1), cert("d", 0)), scanAll(s));
        var first = plane.listLetsEncryptCert(caller, pull, new CollectionRuntime.PageParams(2, null));
        assertEquals(List.of(cert("a", 1), cert("b", 0)), first.items, "within its grace a soft deletion is listed");

        // A page is one store time: c expires between the pages, so the later page
        // leaves it out and nothing already returned is taken back.
        now.set(1700);
        var second = plane.listLetsEncryptCert(caller, pull, new CollectionRuntime.PageParams(2, first.nextAfter));
        assertEquals(List.of(cert("d", 0)), second.items);
        assertEquals(2, second.total);
        assertEquals(java.util.Set.of(cert("b", 0), cert("d", 0)), scanAll(s), "a new query never sees them");
        assertEquals(2, plane.getLetsEncryptCertCount(caller, handle).getCount());
        List<LetsEncryptCert> snapshot = new ArrayList<>();
        s.scanSnapshot(TYPE, LetsEncryptCert.class, snapshot);
        assertEquals(java.util.Set.of(cert("b", 0), cert("d", 0)), java.util.Set.copyOf(snapshot));
        snapshot.clear();
        plane.watchLetsEncryptCertChanges(caller, Query.WatchLetsEncryptCertChangesRequest.newBuilder()
                .setNamespace(NS).build()).snapshot.forEachRemaining(snapshot::add);
        assertEquals(java.util.Set.of(cert("b", 0), cert("d", 0)), java.util.Set.copyOf(snapshot),
                "a watch's snapshot never sees them");
        snapshot.clear();
        plane.watchLetsEncryptCert(caller, handle).snapshot.forEachRemaining(snapshot::add);
        assertEquals(java.util.Set.of(cert("b", 0), cert("d", 0)), java.util.Set.copyOf(snapshot));
    }

    @Test
    @Timeout(30)
    void watchNeverHandsOnAnExpiredRow(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume) throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var s = clocked(types, volume, now);
        Iterator<ChangeFeed.Change> live = s.feed().watch(TYPE, NS);
        long x = put(s, type, cert("x", 0));
        long a = put(s, type, cert("a", 1));
        long b = put(s, type, cert("b", 0));
        waitFor(() -> s.feed().lastRevision(TYPE) == b);
        assertEquals(x, live.next().revision);
        // Before a's deadline a resume across it relists too, and is not told that it expired.
        var early = assertThrows(ProtoException.class, () -> s.watchRevision(TYPE, x, () -> 0));
        assertEquals(ProtoException.OUT_OF_RANGE, early.getCode());
        assertFalse(early.getMessage().contains("expired;"), early.getMessage());

        now.set(1500);
        // A change that reaches a watch after its row's deadline ends the watch.
        var ended = assertThrows(io.grpc.StatusRuntimeException.class, live::next);
        assertEquals(io.grpc.Status.Code.UNAVAILABLE, ended.getStatus().getCode());
        // A new subscription's history starts after it.
        assertEquals(b, s.feed().watch(TYPE, NS).next().revision);
        // A resume that would need it relists; one after it does not.
        assertEquals(ProtoException.OUT_OF_RANGE, code(() -> s.watchRevision(TYPE, x, () -> 0)));
        assertEquals(b, s.watchRevision(TYPE, a, () -> b));
        var registry = new java.util.HashMap<String, StratumRecordMaps.Handle>();
        var plane = new StratumRecordMaps(() -> new StratumStores(s.hazelcast()), () -> s, () -> registry);
        assertEquals(ProtoException.OUT_OF_RANGE, code(() -> plane.watchLetsEncryptCertChanges(
                new Caller("{\"namespace\":\"" + NS + "\",\"sub\":\"owner\"}", ""),
                Query.WatchLetsEncryptCertChangesRequest.newBuilder().setNamespace(NS).setFromRevision(x).build())),
                "the generated Watch relists too");
    }

    /**
     * A watch end that says a row expired is a hiding decision like a Get's or a page's: it waits for the
     * journal's clock floor, so a restart with the wall clock behind the deadline (and the monotonic clock
     * restarted with it) does not show the row to the watcher's relist. The restart is a shutdown, which
     * appends nothing, so it leaves the journal as a crash would. Without the floor
     * (mutant M16) the restart starts at the last write's floor, 1000, and the relist shows a again.
     */
    @Test
    @Timeout(30)
    void aWatchEndForAnExpiredRowSurvivesARestartBehindTheDeadline(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path volume) throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var mono = new java.util.concurrent.atomic.AtomicLong(50);
        var s = clocked(types, volume, now, mono);
        Iterator<ChangeFeed.Change> live = s.feed().watch(TYPE, NS);
        long x = put(s, type, cert("x", 0));
        long a = put(s, type, cert("a", 1));
        waitFor(() -> s.feed().lastRevision(TYPE) == a);
        assertEquals(x, live.next().revision);

        now.set(1500);
        mono.set(550);
        var ended = assertThrows(io.grpc.StatusRuntimeException.class, live::next);
        assertEquals(io.grpc.Status.Code.UNAVAILABLE, ended.getStatus().getCode());
        assertTrue(ended.getStatus().getDescription().contains("expired"), ended.getStatus().getDescription());
        restart();

        now.set(1200);
        mono.set(7);
        var next = clocked(types, volume, now, mono);
        assertEquals(java.util.Set.of(cert("x", 0)), scanAll(next), "the watcher's relist never shows a again");
        assertEquals(ProtoException.NOT_FOUND, code(() -> next.get(TYPE, type.keyOf(cert("a", 1)), NS, "")));
    }

    /**
     * The history cut is a hiding decision too: a new subscription leaves the expired change out only once the
     * journal's floor keeps its deadline. Without the floor (mutant M17) a restart behind the deadline shows the
     * row that subscription was never handed.
     */
    @Test
    @Timeout(30)
    void aHistoryCutSurvivesARestartBehindTheDeadline(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var mono = new java.util.concurrent.atomic.AtomicLong(50);
        var s = clocked(types, volume, now, mono);
        put(s, type, cert("a", 1));
        long b = put(s, type, cert("b", 0));
        waitFor(() -> s.feed().lastRevision(TYPE) == b);

        now.set(1500);
        mono.set(550);
        assertEquals(b, s.feed().watch(TYPE, NS).next().revision, "the history is cut after a");
        restart();

        now.set(1200);
        mono.set(7);
        var next = clocked(types, volume, now, mono);
        assertEquals(java.util.Set.of(cert("b", 0)), scanAll(next), "a relist never shows a again");
        assertEquals(ProtoException.NOT_FOUND, code(() -> next.get(TYPE, type.keyOf(cert("a", 1)), NS, "")));
    }

    /**
     * The watch runtime interrupts a drain when its last watcher leaves, and the drain is the thread that
     * reaches an expired change. Its floor append runs on the store's own thread, so the interrupt only stops
     * the drain waiting: the watch ends without saying why, the append completes, and the journal stays usable.
     * Run on the drain (mutant M18), the drain cannot stop waiting: the journal's file I/O runs on its own
     * thread and is waited for uninterruptibly (the interrupt would otherwise close the journal's file), so the
     * watch does not end when its last watcher leaves.
     */
    @Test
    @Timeout(30)
    void aDrainInterruptedDuringTheFloorAppendLeavesTheJournalUsable(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path volume) throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var mono = new java.util.concurrent.atomic.AtomicLong(50);
        var pause = new java.util.concurrent.atomic.AtomicBoolean();
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var s = clocked(types, volume, (dir, tail) -> {
            if (pause.getAndSet(false)) {
                entered.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    throw new IllegalStateException(e);
                }
            }
        }, now, mono);
        Iterator<ChangeFeed.Change> live = s.feed().watch(TYPE, NS);
        long x = put(s, type, cert("x", 0));
        long a = put(s, type, cert("a", 1));
        waitFor(() -> s.feed().lastRevision(TYPE) == a);
        assertEquals(x, live.next().revision);

        var drainThread = new java.util.concurrent.atomic.AtomicReference<Thread>();
        ExecutorService drain = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "drain");
            drainThread.set(t);
            return t;
        });
        try {
            // Read before the pause: nextSeq() takes the ticket lock, which the paused append holds.
            long seq = s.nextSeq();
            now.set(1500);
            mono.set(550);
            pause.set(true);
            Future<ChangeFeed.Change> next = drain.submit(live::next);
            assertTrue(entered.await(10, TimeUnit.SECONDS), "the floor append started");
            // Nothing else holds a lock the drain takes in the store, so it parks there only in
            // holdExpiry's wait for the hold thread.
            waitFor(() -> next.isDone() || parkedInStore(drainThread.get()));
            assertFalse(next.isDone(), "the drain waits for the floor");
            drainThread.get().interrupt();
            var failure = assertThrows(java.util.concurrent.ExecutionException.class,
                    () -> next.get(10, TimeUnit.SECONDS));
            var ended = (io.grpc.StatusRuntimeException) failure.getCause();
            assertEquals(io.grpc.Status.Code.UNAVAILABLE, ended.getStatus().getCode());
            assertFalse(ended.getStatus().getDescription().contains("expired"), ended.getStatus().getDescription());
            release.countDown();
            // A page at 1500 hides a. Its floor wait returns at once if the hold's floor is acked, or else
            // waits for its turn after the hold's append. Either way it answers only if that append was acked:
            // a failed one leaves the store out of sync, and nothing here replays.
            assertEquals(java.util.Set.of(cert("x", 0)), scanAll(s));
            assertTrue(s.inSync(), "the journal took the floor, with no replay");
            assertEquals(seq + 1, s.nextSeq(), "only the hold appended: its floor covers a, so the page appended nothing");
        } finally {
            release.countDown();
            drain.shutdownNow();
        }
        restart();

        // Only the hold's append journalled 1500.
        now.set(1200);
        mono.set(7);
        var next = clocked(types, volume, now, mono);
        assertEquals(java.util.Set.of(cert("x", 0)), scanAll(next), "the floor was kept");
    }

    /**
     * The floor wait takes the store's gate on its own thread, behind any replay queued for it, so a caller
     * holding the gate could deadlock with that replay. Such a call is refused, and the watch ends without
     * saying why. Without the refusal (mutant M19) the wait goes ahead under the gate, and the cut with it.
     */
    @Test
    @Timeout(30)
    void aFloorWaitUnderTheGateIsRefused(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var mono = new java.util.concurrent.atomic.AtomicLong(50);
        var s = clocked(types, volume, now, mono);
        put(s, type, cert("a", 1));
        long b = put(s, type, cert("b", 0));
        waitFor(() -> s.feed().lastRevision(TYPE) == b);
        now.set(1500);
        mono.set(550);
        var inside = new java.util.concurrent.atomic.AtomicReference<Iterator<ChangeFeed.Change>>();
        // watchRevision runs its snapshot under the gate.
        s.watchRevision(TYPE, 0, () -> {
            inside.set(s.feed().watch(TYPE, NS));
            return 0;
        });
        var ended = assertThrows(io.grpc.StatusRuntimeException.class, inside.get()::next);
        assertEquals(io.grpc.Status.Code.UNAVAILABLE, ended.getStatus().getCode());
        assertFalse(ended.getStatus().getDescription().contains("expired"), ended.getStatus().getDescription());
        assertEquals(b, s.feed().watch(TYPE, NS).next().revision, "outside the gate the same cut goes ahead");
    }

    /**
     * A deadline the acked floor already covers needs no append, so the sequencer's feed holds it even under
     * the gate; the floor is published once the gate is released, before the snapshot answers. Refused
     * there, the cut would end the watch for nothing.
     */
    @Test
    @Timeout(30)
    void anAckedDeadlineIsHeldUnderTheGateOnTheSequencer(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var mono = new java.util.concurrent.atomic.AtomicLong(50);
        var s = clocked(types, volume, now, mono);
        put(s, type, cert("a", 1));
        long b = put(s, type, cert("b", 0));
        now.set(1600);
        mono.set(650);
        // c's append carries 1600, past a's deadline (1500), and is acked.
        long c = put(s, type, cert("c", 0));
        waitFor(() -> s.feed().lastRevision(TYPE) == c);
        var inside = new java.util.concurrent.atomic.AtomicReference<Iterator<ChangeFeed.Change>>();
        s.watchRevision(TYPE, 0, () -> {
            inside.set(s.feed().watch(TYPE, NS));
            return 0;
        });
        assertEquals(1600L, s.hazelcast().getMap(RecordStore.META_MAP).get(RecordStore.CLOCK_FLOOR),
                "published when the gate was released");
        assertEquals(b, inside.get().next().revision, "the history is cut after a under the gate");
    }

    /** Makes every write to {@code stratum.meta} fail while armed. */
    static final class MetaRefuses implements com.hazelcast.map.MapInterceptor {
        static final java.util.concurrent.atomic.AtomicBoolean ARMED = new java.util.concurrent.atomic.AtomicBoolean();

        @Override
        public Object interceptGet(Object value) {
            return null;
        }

        @Override
        public void afterGet(Object value) {
        }

        @Override
        public Object interceptPut(Object oldValue, Object newValue) {
            if (ARMED.get()) {
                throw new IllegalStateException("injected stratum.meta failure");
            }
            return null;
        }

        @Override
        public void afterPut(Object value) {
        }

        @Override
        public Object interceptRemove(Object removedValue) {
            return null;
        }

        @Override
        public void afterRemove(Object value) {
        }
    }

    /**
     * Another member's time is floored at the clock floor in {@code stratum.meta}, so an answer that hides a row
     * goes out only once the floor that hides it is published there (D5). While the publish fails, every such
     * answer (a page, a Get, a watch's history cut, a write refused on the expired row) fails UNAVAILABLE
     * without saying the row expired, and a read that hides nothing still answers. That holds also after the
     * floor was published once and {@code stratum.meta} lost it. Once {@code stratum.meta} takes writes again
     * the next hiding answer publishes the floor.
     */
    @Test
    @Timeout(30)
    void aFloorPublishFailureFailsOnlyTheAnswersThatHide(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var mono = new java.util.concurrent.atomic.AtomicLong(50);
        var s = clocked(types, volume, now, mono);
        put(s, type, cert("a", 1));
        long b = put(s, type, cert("b", 0));
        now.set(1600);
        mono.set(650);
        long c = put(s, type, cert("c", 0));
        waitFor(() -> s.feed().lastRevision(TYPE) == c);
        IMap<String, Long> meta = s.hazelcast().getMap(RecordStore.META_MAP);
        assertEquals(java.util.Set.of(cert("b", 0), cert("c", 0)), scanAll(s));
        assertEquals(1600L, meta.get(RecordStore.CLOCK_FLOOR), "published by the page that hid a");
        meta.remove(RecordStore.CLOCK_FLOOR);
        String interceptor = meta.addInterceptor(new MetaRefuses());
        MetaRefuses.ARMED.set(true);
        try {
            assertEquals(ProtoException.UNAVAILABLE, code(() -> scanAll(s)),
                    "a page that would hide a, now that stratum.meta lost the floor");
            assertEquals(ProtoException.UNAVAILABLE, code(() -> s.get(TYPE, type.keyOf(cert("a", 1)), NS, "")),
                    "a Get that would hide a");
            assertEquals(ProtoException.UNAVAILABLE, code(() -> s.write(WriteOp.insertIfAbsent(type, cert("a", 0),
                    type.durability()), "")), "a write refused on the expired row");
            var ended = assertThrows(io.grpc.StatusRuntimeException.class, s.feed().watch(TYPE, NS)::next,
                    "a watch whose history cut would hide a");
            assertEquals(io.grpc.Status.Code.UNAVAILABLE, ended.getStatus().getCode());
            assertFalse(ended.getStatus().getDescription().contains("expired"), ended.getStatus().getDescription());
            assertEquals(b, s.get(TYPE, type.keyOf(cert("b", 0)), NS, "").revision, "a Get that hides nothing");
        } finally {
            MetaRefuses.ARMED.set(false);
            meta.removeInterceptor(interceptor);
        }
        assertNull(meta.get(RecordStore.CLOCK_FLOOR));
        assertEquals(java.util.Set.of(cert("b", 0), cert("c", 0)), scanAll(s));
        assertEquals(1600L, meta.get(RecordStore.CLOCK_FLOOR), "the next hiding answer published it");
        assertEquals(b, s.feed().watch(TYPE, NS).next().revision, "the history is cut after a");
        assertEquals(ProtoException.FAILED_PRECONDITION, code(() -> s.write(WriteOp.insertIfAbsent(type,
                cert("a", 0), type.durability()), "")), "the expired row takes no write");
    }

    /**
     * Only the acked floor is ever published or taken as held: while a write's append carries a floor past a
     * deadline but is not acked yet, a page that hides the row waits for that ack, and nothing above the
     * acked floor reaches {@code stratum.meta} meanwhile.
     */
    @Test
    @Timeout(30)
    void aFloorAppendedButNotAckedIsNeitherHeldNorPublished(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var mono = new java.util.concurrent.atomic.AtomicLong(50);
        var pause = new java.util.concurrent.atomic.AtomicBoolean();
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var s = clocked(types, volume, (dir, tail) -> {
            if (pause.getAndSet(false)) {
                entered.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    throw new IllegalStateException(e);
                }
            }
        }, now, mono);
        put(s, type, cert("a", 1));
        put(s, type, cert("b", 0));
        IMap<String, Long> meta = s.hazelcast().getMap(RecordStore.META_MAP);
        ExecutorService writer = Executors.newSingleThreadExecutor();
        ExecutorService pages = Executors.newSingleThreadExecutor();
        try {
            now.set(1600);
            mono.set(650);
            pause.set(true);
            // c's append carries 1600, past a's deadline (1500); its line waits before it is written.
            Future<Long> c = writer.submit(() -> put(s, type, cert("c", 0)));
            assertTrue(entered.await(10, TimeUnit.SECONDS));
            Future<java.util.Set<LetsEncryptCert>> page = pages.submit(() -> scanAll(s));
            assertThrows(java.util.concurrent.TimeoutException.class, () -> page.get(1, TimeUnit.SECONDS),
                    "the journal's floor (1600) leads the acked floor (1000): the page waits for the ack");
            assertNull(meta.get(RecordStore.CLOCK_FLOOR), "no floor above the acked one is published");
            release.countDown();
            c.get(10, TimeUnit.SECONDS);
            assertEquals(java.util.Set.of(cert("b", 0)), page.get(10, TimeUnit.SECONDS));
            assertEquals(1600L, meta.get(RecordStore.CLOCK_FLOOR));
        } finally {
            release.countDown();
            writer.shutdownNow();
            pages.shutdownNow();
        }
    }

    @Test
    @Timeout(30)
    void replayNeverRedeliversAnExpiredRow(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var s = clocked(types, volume, now);
        var log = lastLog;
        long b = put(s, type, cert("b", 0));
        var watch = s.feed().watch(TYPE, NS);
        assertEquals(b, watch.next().revision);
        // A flagged write forced to the journal but never applied, stamped 1000.
        log.append(RedoAppend.newBuilder().setDurability(type.durability()).setSeq(s.nextSeq())
                .addChanges(putChange(cert("a", 1), b + 1).toBuilder().setDeletedAtMs(1000)).build()).join();
        assertEquals(ProtoException.UNAVAILABLE, code(() -> put(s, type, cert("c", 0))));
        now.set(1600);
        s.catchUp();
        var ended = assertThrows(io.grpc.StatusRuntimeException.class, watch::next,
                "the replayed change is past its deadline: never delivered as live");
        assertEquals(io.grpc.Status.Code.UNAVAILABLE, ended.getStatus().getCode());
        assertEquals(ProtoException.NOT_FOUND, code(() -> s.get(TYPE, type.keyOf(cert("a", 1)), NS, "")));
        assertEquals(java.util.Set.of(cert("b", 0)), scanAll(s));
    }

    @Test
    @Timeout(30)
    void undeleteAfterTheDeadlineIsRefusedBeforeAnyPurge(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var s = clocked(types, volume, now);
        long a = put(s, type, cert("a", 1));
        put(s, type, cert("b", 1));
        var key = type.keyOf(cert("a", 1));
        var local = type.durability();
        now.set(1499);
        put(s, type, cert("b", 0));
        assertEquals(0, s.get(TYPE, type.keyOf(cert("b", 0)), NS, "").deletedAtMs, "inside the grace it may come back");

        now.set(1500);
        assertEquals(ProtoException.FAILED_PRECONDITION, code(() -> put(s, type, cert("a", 0))), "no undelete");
        assertEquals(ProtoException.FAILED_PRECONDITION, code(() -> put(s, type, cert("a", 2))), "no rewrite");
        assertEquals(ProtoException.NOT_FOUND,
                code(() -> s.write(WriteOp.replaceIfRevision(type, cert("a", 0), a, local), "")));
        assertEquals(ProtoException.NOT_FOUND,
                code(() -> s.write(WriteOp.replaceIfRevision(type, cert("a", 0), a + 99, local), "")),
                "a stale revision is not told the hidden row's revision");
        assertEquals(ProtoException.PERMISSION_DENIED, code(() -> put(s, type, cert("a", "/tenants/other01", 0))),
                "another namespace learns nothing about the deletion");
        assertEquals(ProtoException.ALREADY_EXISTS,
                code(() -> s.write(WriteOp.insertIfAbsent(type, cert("a", "/tenants/other01", 0), local), "")));
        assertEquals(ProtoException.NOT_FOUND, code(() -> s.write(WriteOp.replaceIfPresent(type, cert("a", 0), local), "")));
        assertEquals(ProtoException.NOT_FOUND, code(() -> s.write(WriteOp.delete(type, key, NS, local), "")));
        assertEquals(ProtoException.FAILED_PRECONDITION,
                code(() -> s.write(WriteOp.insertIfAbsent(type, cert("a", 0), local), "")), "no re-create");
        assertEquals(ProtoException.FAILED_PRECONDITION, code(() -> s.apply(ops(put(cert("z", 0)), put(cert("a", 0))))),
                "one refused op refuses the whole Apply");
        assertNull(rows(s).get("z"));

        // The first refusal waited for the floor: neither a clock stepped back nor a
        // restart behind the deadline reopens it.
        now.set(1200);
        assertEquals(ProtoException.FAILED_PRECONDITION, code(() -> put(s, type, cert("a", 0))));
        restart();
        var next = clocked(types, volume, now);
        assertEquals(ProtoException.FAILED_PRECONDITION, code(() -> put(next, type, cert("a", 0))));
        assertEquals(ProtoException.NOT_FOUND, code(() -> next.get(TYPE, key, NS, "")));
    }

    /**
     * Another namespace's write to an expired row is refused exactly as on a live row: the same answer, and
     * no floor appended or waited for, which would tell that caller the row's deletion has expired.
     */
    @Test
    @Timeout(30)
    void anotherNamespacesWriteToAnExpiredRowAnswersAsForALiveRow(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path volume) throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var s = clocked(types, volume, now);
        put(s, type, cert("a", 1));
        put(s, type, cert("b", 0));
        var local = type.durability();
        String other = "/tenants/other01";
        now.set(1500);
        long seq = s.nextSeq();
        for (String id : List.of("b", "a")) {
            String row = id.equals("a") ? "expired a" : "live b";
            assertEquals(ProtoException.PERMISSION_DENIED, code(() -> put(s, type, cert(id, other, 0))), row);
            assertEquals(ProtoException.ALREADY_EXISTS,
                    code(() -> s.write(WriteOp.insertIfAbsent(type, cert(id, other, 0), local), "")), row);
            assertEquals(ProtoException.NOT_FOUND,
                    code(() -> s.write(WriteOp.replaceIfPresent(type, cert(id, other, 0), local), "")), row);
            assertEquals(ProtoException.NOT_FOUND,
                    code(() -> s.write(WriteOp.delete(type, type.keyOf(cert(id, 0)), other, local), "")), row);
            assertEquals(seq, s.nextSeq(), row + ": nothing appended, so no floor either");
        }
    }

    @Test
    @Timeout(30)
    void anUndeleteDecidedBeforeTheDeadlineIsNotHiddenByAConcurrentPage(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path volume) throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var pause = new java.util.concurrent.atomic.AtomicBoolean();
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var s = clocked(types, volume, (dir, tail) -> {
            if (pause.getAndSet(false)) {
                entered.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    throw new IllegalStateException(e);
                }
            }
        }, now, now);
        put(s, type, cert("a", 1));
        put(s, type, cert("b", 0));

        ExecutorService writer = Executors.newSingleThreadExecutor();
        var reader = new java.util.concurrent.atomic.AtomicReference<Thread>();
        ExecutorService pages = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "page");
            reader.set(t);
            return t;
        });
        try {
            // The undelete takes its time (1499) and its turn, then waits on the journal.
            now.set(1499);
            pause.set(true);
            Future<Long> undelete = writer.submit(() -> put(s, type, cert("a", 0)));
            assertTrue(entered.await(10, TimeUnit.SECONDS));
            // A page at the deadline finds a still flagged in its reader. It may not
            // answer with a hidden until every earlier turn has been applied.
            now.set(1500);
            Future<java.util.Set<LetsEncryptCert>> filtered = pages.submit(() -> {
                java.util.Set<LetsEncryptCert> seen = new java.util.HashSet<>();
                s.scan(TYPE, LetsEncryptCert.class, row -> !"a".equals(row.getCertSetId()), seen::add);
                return seen;
            });
            assertEquals(java.util.Set.of(cert("b", 0)), filtered.get(10, TimeUnit.SECONDS),
                    "a page whose filter leaves a out decides nothing about a, so it neither waits nor hides");
            Future<java.util.Set<LetsEncryptCert>> page = pages.submit(() -> scanAll(s));
            // The page has hidden a and is waiting for the floor, behind the undelete's turn. Nothing
            // else holds the gate or the clock's lock, so holdTime is its only wait in the store.
            waitFor(() -> page.isDone() || parkedInStore(reader.get()));
            assertFalse(page.isDone(), "the page must wait for the undelete's turn");
            release.countDown();
            undelete.get(10, TimeUnit.SECONDS);
            var failure = assertThrows(java.util.concurrent.ExecutionException.class,
                    () -> page.get(10, TimeUnit.SECONDS));
            assertEquals(ProtoException.UNAVAILABLE, ((ProtoException) failure.getCause()).getCode(),
                    "a row it hid is back: the page is retried, not answered");
            assertEquals(java.util.Set.of(cert("a", 0), cert("b", 0)), scanAll(s));
        } finally {
            release.countDown();
            writer.shutdownNow();
            pages.shutdownNow();
        }
    }

    /**
     * The Get counterpart of the page race: an undelete decided at 1499 waits on the journal while a Get at
     * 1500 arrives. The undelete holds the entry's lock from before its ticket until it is applied, and the
     * Get takes that lock before it reads the row, so the Get reads the undeleted row; it never answers
     * NOT_FOUND for a row that is then back. Without the Get's entry lock (mutant M12) it reads a still
     * flagged, waits in holdTime behind the undelete's turn and answers NOT_FOUND.
     */
    @Test
    @Timeout(30)
    void aGetAtTheDeadlineWaitsForAnUndeleteDecidedBeforeIt(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var pause = new java.util.concurrent.atomic.AtomicBoolean();
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var s = clocked(types, volume, (dir, tail) -> {
            if (pause.getAndSet(false)) {
                entered.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    throw new IllegalStateException(e);
                }
            }
        }, now, now);
        put(s, type, cert("a", 1));
        var key = type.keyOf(cert("a", 1));

        ExecutorService writer = Executors.newSingleThreadExecutor();
        var reader = new java.util.concurrent.atomic.AtomicReference<Thread>();
        ExecutorService gets = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "get");
            reader.set(t);
            return t;
        });
        try {
            now.set(1499);
            pause.set(true);
            Future<Long> undelete = writer.submit(() -> put(s, type, cert("a", 0)));
            assertTrue(entered.await(10, TimeUnit.SECONDS));
            now.set(1500);
            Future<RecordStore.Stored> get = gets.submit(() -> s.get(TYPE, key, NS, ""));
            // Parked before it answers: on the entry's lock, which the undelete holds (or, had it read
            // the flagged row, in holdTime behind the undelete's turn).
            waitFor(() -> get.isDone() || parkedInStore(reader.get()));
            assertFalse(get.isDone(), "the Get must wait for the undelete");
            release.countDown();
            long revision = undelete.get(10, TimeUnit.SECONDS);
            RecordStore.Stored stored = get.get(10, TimeUnit.SECONDS);
            assertEquals(revision, stored.revision, "the Get answers the undeleted row");
            assertEquals(0, stored.deletedAtMs);
            assertEquals(revision, s.get(TYPE, key, NS, "").revision);
        } finally {
            release.countDown();
            writer.shutdownNow();
            gets.shutdownNow();
        }
    }

    /**
     * Purge (stratum#89): a soft deletion is removed for good once the store's time reaches its stamp plus its
     * grace, and not a millisecond before. Undelete after the purge is NOT_FOUND, and the key is free again.
     * The purge is journalled: a restart with the wall clock behind the deadline does not bring the row back.
     */
    @Test
    @Timeout(60)
    void aPurgeRemovesADeletionPastItsGraceForGood(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var s = clocked(types, volume, now);
        long a = put(s, type, cert("a", 1));
        now.set(1200);
        put(s, type, cert("b", 1));
        put(s, type, cert("live", 0));
        var key = type.keyOf(cert("a", 1));
        var local = type.durability();

        now.set(1499);
        assertEquals(0, s.purgeExpired(), "inside the grace nothing is purged");
        assertEquals(3, rows(s).size());

        now.set(1500);
        assertEquals(1, s.purgeExpired(), "the deadline is the deletion's stamp plus its grace");
        assertEquals(java.util.Set.of(cert("b", 1), cert("live", 0)), new java.util.HashSet<>(rows(s).values()));
        assertEquals(0, s.revision(TYPE, key), "its revision goes with it");
        assertEquals(0, s.purgeExpired(), "b's deadline is 1700");
        assertEquals(ProtoException.NOT_FOUND,
                code(() -> s.write(WriteOp.replaceIfRevision(type, cert("a", 0), a, local), "")), "no undelete");
        assertEquals(ProtoException.NOT_FOUND,
                code(() -> s.write(WriteOp.replaceIfPresent(type, cert("a", 0), local), "")), "no undelete");
        assertEquals(ProtoException.NOT_FOUND, code(() -> s.write(WriteOp.delete(type, key, NS, local), "")));
        assertEquals(ProtoException.NOT_FOUND, code(() -> s.get(TYPE, key, NS, "")));
        restart();

        now.set(1200);
        var next = clocked(types, volume, now);
        assertNull(rows(next).get(EntryId.mapKey(key)), "the purge is journalled: a replay keeps it");
        assertEquals(ProtoException.NOT_FOUND, code(() -> next.get(TYPE, key, NS, "")));
        long fresh = put(next, type, cert("a", 0));
        assertTrue(fresh > a);
        assertEquals(0, next.get(TYPE, key, NS, "").deletedAtMs, "the key is free: a new row");
        put(next, type, cert("c", 1));
        assertEquals(1500, next.get(TYPE, type.keyOf(cert("c", 1)), NS, "").deletedAtMs,
                "the purge sweep's lines kept the store's time at 1500, so no grace starts earlier");
    }

    /**
     * A purge decides by the store's time (D5), never by the wall clock: a wall clock far ahead moves the
     * store's time only within its bound, so nothing is purged early; and after a restart with the wall clock
     * behind the deadline, the journal's floor (which the Get that hid the row left there) lets it go ahead.
     */
    @Test
    @Timeout(60)
    void aPurgeUsesTheStoresTimeNotTheWallClock(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var mono = new java.util.concurrent.atomic.AtomicLong(0);
        var s = clocked(types, volume, now::get, mono, Duration.ofMillis(100), 5);
        put(s, type, cert("a", 1));
        var key = type.keyOf(cert("a", 1));
        now.set(1_000_000);
        assertEquals(0, s.purgeExpired(), "a jump of the wall clock is not the store's time");
        assertEquals(1000, s.get(TYPE, key, NS, "").deletedAtMs, "inside its grace by the store's time");

        // 500 ms of real time, plus 5 % of it: the store's time is 1525.
        mono.set(500);
        assertEquals(ProtoException.NOT_FOUND, code(() -> s.get(TYPE, key, NS, "")), "hidden, and journalled");
        restart();

        now.set(1200);
        mono.set(0);
        var next = clocked(types, volume, now::get, mono, Duration.ofMillis(100), 5);
        assertEquals(1, next.purgeExpired(), "the journal's floor holds the store's time past the deadline");
        assertNull(rows(next).get(EntryId.mapKey(key)));
    }

    /**
     * The purge counterpart of the Get race: an undelete decided at 1499 waits on the journal while a sweep at
     * 1500 still reads the row flagged and expired. Holding the floor at the deadline waits for the undelete's
     * turn, and the purge decides under the entry's lock against the row as it then stands, so the undeleted
     * row is kept: a purge never acts on a row whose change is not yet acked.
     */
    @Test
    @Timeout(30)
    void aPurgeKeepsARowUndeletedBeforeItsDeadline(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var pause = new java.util.concurrent.atomic.AtomicBoolean();
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var s = clocked(types, volume, (dir, tail) -> {
            if (pause.getAndSet(false)) {
                entered.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    throw new IllegalStateException(e);
                }
            }
        }, now, now);
        put(s, type, cert("a", 1));
        var key = type.keyOf(cert("a", 1));

        ExecutorService writer = Executors.newSingleThreadExecutor();
        var sweeper = new java.util.concurrent.atomic.AtomicReference<Thread>();
        ExecutorService sweeps = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "purge");
            sweeper.set(t);
            return t;
        });
        try {
            now.set(1499);
            pause.set(true);
            Future<Long> undelete = writer.submit(() -> put(s, type, cert("a", 0)));
            assertTrue(entered.await(10, TimeUnit.SECONDS));
            now.set(1500);
            Future<Integer> purge = sweeps.submit(s::purgeExpired);
            // Parked behind the undelete, which holds the ticket lock while its line waits: no other thread
            // holds the gate or the clock's lock.
            waitFor(() -> purge.isDone() || parkedInStore(sweeper.get()));
            assertFalse(purge.isDone(), "the purge must wait for the undelete");
            release.countDown();
            long revision = undelete.get(10, TimeUnit.SECONDS);
            assertEquals(0, purge.get(10, TimeUnit.SECONDS), "the undeleted row is kept");
            RecordStore.Stored stored = s.get(TYPE, key, NS, "");
            assertEquals(revision, stored.revision);
            assertEquals(0, stored.deletedAtMs);
        } finally {
            release.countDown();
            writer.shutdownNow();
            sweeps.shutdownNow();
        }
    }

    /**
     * A purge is decided only by what the journal acked. A sweep behind an undelete whose append fails (its
     * outcome unknown until the replay) is refused: holding the floor at the deadline needs an append behind
     * the undelete's, and the journal refuses every append until the store replays. A purge whose own append
     * fails purges nothing and leaves the store out of sync; the replay decides it, and the next sweep purges.
     */
    @Test
    @Timeout(30)
    void aPurgeIsDecidedOnlyByWhatTheJournalAcked(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var pause = new java.util.concurrent.atomic.AtomicBoolean();
        var fail = new java.util.concurrent.atomic.AtomicBoolean();
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var s = clocked(types, volume, (dir, tail) -> {
            if (pause.getAndSet(false)) {
                entered.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    throw new IllegalStateException(e);
                }
            }
            if (fail.getAndSet(false)) {
                throw new java.io.UncheckedIOException(new java.io.IOException("injected disk failure"));
            }
        }, now, now);
        put(s, type, cert("a", 1));
        var key = type.keyOf(cert("a", 1));

        ExecutorService writer = Executors.newSingleThreadExecutor();
        var sweeper = new java.util.concurrent.atomic.AtomicReference<Thread>();
        ExecutorService sweeps = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "purge");
            sweeper.set(t);
            return t;
        });
        try {
            now.set(1499);
            pause.set(true);
            fail.set(true);
            Future<Long> undelete = writer.submit(() -> put(s, type, cert("a", 0)));
            assertTrue(entered.await(10, TimeUnit.SECONDS));
            now.set(1500);
            Future<Integer> purge = sweeps.submit(s::purgeExpired);
            waitFor(() -> purge.isDone() || parkedInStore(sweeper.get()));
            release.countDown();
            assertEquals(ProtoException.UNAVAILABLE, causeCode(undelete), "the undelete's outcome is unknown");
            assertEquals(ProtoException.UNAVAILABLE, causeCode(purge), "the purge behind it is refused");
            assertEquals(cert("a", 1), rows(s).get(EntryId.mapKey(key)), "nothing purged");
        } finally {
            release.countDown();
            writer.shutdownNow();
            sweeps.shutdownNow();
        }
        s.catchUp();
        assertEquals(cert("a", 1), rows(s).get(EntryId.mapKey(key)), "the undelete never reached the journal");

        // The floor at the deadline is acked (a Get hides the row), so the purge's own append is the one that fails.
        assertEquals(ProtoException.NOT_FOUND, code(() -> s.get(TYPE, key, NS, "")));
        fail.set(true);
        assertEquals(ProtoException.UNAVAILABLE, code(s::purgeExpired));
        assertFalse(s.inSync(), "an unacked purge sends the store to replay");
        s.catchUp();
        assertEquals(cert("a", 1), rows(s).get(EntryId.mapKey(key)), "the failed purge never reached the journal");
        assertEquals(1, s.purgeExpired());
        assertNull(rows(s).get(EntryId.mapKey(key)));
    }

    private static int causeCode(Future<?> f) throws InterruptedException, java.util.concurrent.TimeoutException {
        try {
            f.get(10, TimeUnit.SECONDS);
        } catch (java.util.concurrent.ExecutionException e) {
            return org.junit.jupiter.api.Assertions.assertInstanceOf(ProtoException.class, e.getCause()).getCode();
        }
        throw new AssertionError("expected a refusal");
    }

    /**
     * A purge's change never hands the expired row's bytes to a watcher: a watch that received the soft
     * deletion before its deadline ends at the purge (it relists, and the relist no longer holds the row).
     */
    @Test
    @Timeout(30)
    void aWatcherNeverReceivesAPurgedRowsBytes(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var s = clocked(types, volume, now);
        Iterator<ChangeFeed.Change> watch = s.feed().watch(TYPE, NS);
        put(s, type, cert("a", 1));
        assertEquals(1500, watch.next().deadlineMs, "the soft deletion, received before its deadline");

        now.set(1500);
        assertEquals(1, s.purgeExpired());
        var ended = assertThrows(io.grpc.StatusRuntimeException.class, watch::next, "the purge ends the watch");
        assertEquals(io.grpc.Status.Code.UNAVAILABLE, ended.getStatus().getCode());
        assertTrue(scanAll(s).isEmpty(), "the relist does not hold the row");
    }

    /**
     * The generated watch runtime buffers a scope's changes and hands them on later: to a watcher that has not
     * taken them yet, and, replayed, to one whose snapshot is older. Right before each delivery it asks the
     * plane's {@code WatchSource.deliverable} (tacplus#1303), which asks the feed (stratum#89), and a rejected
     * change relists that watcher instead. Driven here as the generated wrapper drives it: a {@code WatchHub}
     * over the source's changes, and the source's deliverable before each send.
     */
    @Test
    @Timeout(30)
    void aWatchNeverDeliversASoftDeletionPastItsGraceFromItsBuffer(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path volume) throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var s = clocked(types, volume, now);
        var registry = new java.util.HashMap<String, StratumRecordMaps.Handle>();
        var plane = new StratumRecordMaps(() -> new StratumStores(s.hazelcast()), () -> s, () -> registry);
        var req = Query.WatchLetsEncryptCertChangesRequest.newBuilder().setNamespace(NS).build();
        var hub = new CollectionRuntime.WatchHub<Query.LetsEncryptCertWatchChange>(1024, 300);
        List<Iterator<Query.LetsEncryptCertWatchChange>> opened = new ArrayList<>();
        try {
            var live = plane.watchLetsEncryptCertChanges(null, req);
            // A snapshot taken before the soft deletion, whose watch joins the scope after it.
            var older = plane.watchLetsEncryptCertChanges(null, req);
            var liveChanges = hub.watch(live.scope, live.revision, live.changes, c -> c.getRevision());
            opened.add(liveChanges);
            long x = put(s, type, cert("x", 0));
            long a = put(s, type, cert("a", 1));
            var first = liveChanges.next();
            assertEquals(x, first.getRevision());
            var deletion = liveChanges.next();
            assertEquals(a, deletion.getRevision());
            assertTrue(live.deliverable.test(first));
            assertTrue(live.deliverable.test(deletion), "within its grace a soft deletion is delivered");

            now.set(1500);
            assertFalse(live.deliverable.test(deletion),
                    "live: taken from the feed before its deadline, never handed on at or after it");
            assertFalse(live.deliverable.test(first),
                    "nor an earlier change of its type, which may be the expired row's live write (conservative)");
            var replayed = hub.watch(older.scope, older.revision, older.changes, c -> c.getRevision());
            opened.add(replayed);
            var replayedFirst = replayed.next();
            assertEquals(x, replayedFirst.getRevision());
            assertFalse(older.deliverable.test(replayedFirst), "replay: nor the change before it");
            var replayedDeletion = replayed.next();
            assertEquals(a, replayedDeletion.getRevision());
            assertFalse(older.deliverable.test(replayedDeletion), "replay: the buffer's copy is never handed on");
            assertEquals(ProtoException.OUT_OF_RANGE, code(() -> plane.watchLetsEncryptCertChanges(null,
                    req.toBuilder().setFromRevision(x).build())), "resume: across it, the watcher relists");

            // The purge removes it for good, and a relist does not hold it.
            assertEquals(1, s.purgeExpired());
            assertEquals(ProtoException.NOT_FOUND, code(() -> plane.getLetsEncryptCert(null,
                    Query.GetLetsEncryptCertRequest.newBuilder().setCertSetId("a").setNamespace(NS).build())));
            List<LetsEncryptCert> relisted = new ArrayList<>();
            plane.watchLetsEncryptCertChanges(null, req).snapshot.forEachRemaining(relisted::add);
            assertEquals(List.of(cert("x", 0)), relisted);
        } finally {
            for (Iterator<Query.LetsEncryptCertWatchChange> it : opened) {
                ((AutoCloseable) it).close();
            }
        }
    }

    /**
     * The per-delivery check through the real generated stream (tacplus#1303, #1313): the generated RecordMap
     * wrapper served over gRPC, the generated plane, and this store. Two watchers share one scope. One keeps up,
     * and gets a row's live write and then its soft deletion, both within the grace. The other lags: its snapshot
     * is far larger than its flow-control window, so its stream waits on the transport while both changes sit in
     * the scope's buffer. Once the deletion's deadline has passed, it gets OUT_OF_RANGE instead of either frame:
     * not the deletion, and not the row's earlier live bytes.
     */
    @Test
    @Timeout(60)
    void aLaggingWatcherIsRelistedOverTheGeneratedStreamInsteadOfGivenAnExpiredRow(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path volume) throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var s = clocked(types, volume, now);
        var filler = com.google.protobuf.ByteString.copyFrom(new byte[16 * 1024]);
        int big = 40;
        for (int i = 0; i < big; i++) {
            put(s, type, cert("big" + i, 0).toBuilder()
                    .setCertmagicState(CertMagicState.newBuilder().setValue(filler)).build());
        }

        Authorizer authorizer = new Authorizer(sink -> { }) {
            @Override
            public TokenWrapper authorize(String fullMethod, Object request) throws ProtoException {
                String header = Authorizer.AUTH_HEADER_CTX_KEY.get();
                if (header == null || header.isEmpty()) {
                    return null;
                }
                TokenWrapper tw = TokenWrapper.parse(header.replaceFirst("^Bearer ", ""));
                Auth.recordVerifiedToken(tw);
                return tw;
            }
        };
        authorizer.setHostIdentity(NS, "spiffe://cav" + NS + "/services/stratum");
        var registry = new java.util.concurrent.ConcurrentHashMap<String, StratumRecordMaps.Handle>();
        var plane = new StratumRecordMaps(() -> new StratumStores(s.hazelcast()), () -> s, () -> registry);
        Server server = NettyServerBuilder.forPort(0)
                .addService(ServerInterceptors.intercept(new RecordMap(plane, authorizer),
                        Authorizer.headerCaptureInterceptor()))
                .build()
                .start();
        var b64 = java.util.Base64.getUrlEncoder().withoutPadding();
        String token = b64.encodeToString("{\"alg\":\"none\"}".getBytes(java.nio.charset.StandardCharsets.UTF_8))
                + "." + b64.encodeToString(("{\"namespace\":\"" + NS + "\",\"sub\":\"spiffe://cav" + NS
                        + "/services/letsencrypt\"}").getBytes(java.nio.charset.StandardCharsets.UTF_8))
                + ".stub-signature";
        Metadata md = new Metadata();
        md.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER), "Bearer " + token);
        ManagedChannel keepingUp = NettyChannelBuilder.forTarget("localhost:" + server.getPort())
                .negotiationType(NegotiationType.PLAINTEXT).build();
        // Its own connection, with a window a small part of the snapshot, so its stream waits on the transport.
        // Should the transport ever buffer the whole snapshot, the deltas go out before the deadline and this
        // test fails: never a false pass.
        ManagedChannel lagging = NettyChannelBuilder.forTarget("localhost:" + server.getPort())
                .negotiationType(NegotiationType.PLAINTEXT).flowControlWindow(64 * 1024).build();
        Context.CancellableContext ctx = Context.current().withCancellation();
        try {
            var req = Query.WatchLetsEncryptCertChangesRequest.newBuilder().setTargetTenant("acme0001").build();
            Iterator<Query.LetsEncryptCertWatchEvent> up = ctx.call(() -> RecordMapGrpc.newBlockingStub(keepingUp)
                    .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(md))
                    .withDeadlineAfter(30, TimeUnit.SECONDS).watchLetsEncryptCertChanges(req));
            int items = 0;
            while (!up.next().hasSnapshotDone()) {
                items++;
            }
            assertEquals(big, items);
            Iterator<Query.LetsEncryptCertWatchEvent> behind = ctx.call(() -> RecordMapGrpc.newBlockingStub(lagging)
                    .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(md))
                    .withDeadlineAfter(30, TimeUnit.SECONDS).watchLetsEncryptCertChanges(req));
            // Its snapshot was taken (before the writes below) and its stream has begun.
            assertTrue(behind.next().hasSnapshotItem());

            long live = put(s, type, cert("a", 0));
            long deleted = put(s, type, cert("a", 1));
            var first = up.next();
            assertEquals(live, first.getDelta().getRevision());
            var second = up.next();
            assertEquals(deleted, second.getDelta().getRevision(), "within its grace the deletion is delivered");

            now.set(1500);
            items = 1;
            Query.LetsEncryptCertWatchEvent e;
            while (!(e = behind.next()).hasSnapshotDone()) {
                assertTrue(e.hasSnapshotItem(), e.toString());
                items++;
            }
            assertEquals(big, items);
            var relisted = assertThrows(StatusRuntimeException.class, behind::next,
                    "neither buffered change is handed on past the deadline");
            assertEquals(Status.Code.OUT_OF_RANGE, relisted.getStatus().getCode());
        } finally {
            ctx.cancel(null);
            keepingUp.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            lagging.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    /**
     * The snapshot-item check through the real generated stream (tacplus#1321): the generated RecordMap wrapper
     * served over gRPC, the generated plane, and this store. Every row of the snapshot is a soft deletion within
     * its grace when the watch reads it, and the watcher lags: its snapshot is far larger than its flow-control
     * window, so its stream waits on the transport. Once the deadline has passed it gets OUT_OF_RANGE instead of
     * the rest of its snapshot, and no snapshot_done: no row is handed to its transport past the row's deadline.
     * The same holds for a lagging query-handle {@code Watch<T>}, a snapshot with no changes.
     */
    @Test
    @Timeout(60)
    void aLaggingWatcherIsRelistedOverTheGeneratedStreamInsteadOfGivenAnExpiredSnapshotItem(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path volume) throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var s = clocked(types, volume, now);
        var filler = com.google.protobuf.ByteString.copyFrom(new byte[16 * 1024]);
        int big = 40;
        for (int i = 0; i < big; i++) {
            put(s, type, cert("big" + i, 1).toBuilder()
                    .setCertmagicState(CertMagicState.newBuilder().setValue(filler)).build());
        }

        Authorizer authorizer = new Authorizer(sink -> { }) {
            @Override
            public TokenWrapper authorize(String fullMethod, Object request) throws ProtoException {
                String header = Authorizer.AUTH_HEADER_CTX_KEY.get();
                if (header == null || header.isEmpty()) {
                    return null;
                }
                TokenWrapper tw = TokenWrapper.parse(header.replaceFirst("^Bearer ", ""));
                Auth.recordVerifiedToken(tw);
                return tw;
            }
        };
        authorizer.setHostIdentity(NS, "spiffe://cav" + NS + "/services/stratum");
        var registry = new java.util.concurrent.ConcurrentHashMap<String, StratumRecordMaps.Handle>();
        var plane = new StratumRecordMaps(() -> new StratumStores(s.hazelcast()), () -> s, () -> registry);
        Server server = NettyServerBuilder.forPort(0)
                .addService(ServerInterceptors.intercept(new RecordMap(plane, authorizer),
                        Authorizer.headerCaptureInterceptor()))
                .build()
                .start();
        var b64 = java.util.Base64.getUrlEncoder().withoutPadding();
        String token = b64.encodeToString("{\"alg\":\"none\"}".getBytes(java.nio.charset.StandardCharsets.UTF_8))
                + "." + b64.encodeToString(("{\"namespace\":\"" + NS + "\",\"sub\":\"spiffe://cav" + NS
                        + "/services/letsencrypt\"}").getBytes(java.nio.charset.StandardCharsets.UTF_8))
                + ".stub-signature";
        Metadata md = new Metadata();
        md.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER), "Bearer " + token);
        // A window a small part of the snapshot, so its stream waits on the transport. Should the transport ever
        // buffer the whole snapshot, every item goes out before the deadline and this test fails: never a false
        // pass.
        ManagedChannel lagging = NettyChannelBuilder.forTarget("localhost:" + server.getPort())
                .negotiationType(NegotiationType.PLAINTEXT).flowControlWindow(64 * 1024).build();
        ManagedChannel laggingQuery = NettyChannelBuilder.forTarget("localhost:" + server.getPort())
                .negotiationType(NegotiationType.PLAINTEXT).flowControlWindow(64 * 1024).build();
        Context.CancellableContext ctx = Context.current().withCancellation();
        try {
            var req = Query.WatchLetsEncryptCertChangesRequest.newBuilder().setTargetTenant("acme0001").build();
            Iterator<Query.LetsEncryptCertWatchEvent> behind = ctx.call(() -> RecordMapGrpc.newBlockingStub(lagging)
                    .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(md))
                    .withDeadlineAfter(30, TimeUnit.SECONDS).watchLetsEncryptCertChanges(req));
            var query = RecordMapGrpc.newBlockingStub(laggingQuery)
                    .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(md));
            var handle = query.createLetsEncryptCertQuery(Query.OpenLetsEncryptCertQueryRequest.newBuilder()
                    .setTargetTenant("acme0001").setIncludeDeleted(true).build())
                    .toBuilder().setTargetTenant("acme0001").build();
            Iterator<Query.LetsEncryptCertWatchEvent> queried = ctx.call(() -> query
                    .withDeadlineAfter(30, TimeUnit.SECONDS).watchLetsEncryptCert(handle));
            // Their snapshots were read within the grace, and their streams have begun.
            assertTrue(behind.next().hasSnapshotItem());
            assertTrue(queried.next().hasSnapshotItem());

            now.set(1500);
            for (var watch : List.of(behind, queried)) {
                int[] items = {1};
                var relisted = assertThrows(StatusRuntimeException.class, () -> {
                    while (true) {
                        var e = watch.next();
                        assertTrue(e.hasSnapshotItem(), "only items handed to the transport before the deadline: " + e);
                        items[0]++;
                    }
                }, "the rest of the snapshot is not handed on past its rows' deadline");
                assertEquals(Status.Code.OUT_OF_RANGE, relisted.getStatus().getCode());
                assertTrue(items[0] < big, items[0] + " of " + big + " items");
            }
        } finally {
            ctx.cancel(null);
            lagging.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            laggingQuery.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    /**
     * Whether {@code t} is parked (waiting or blocked) with a {@link RecordStore} frame on its stack. Matched
     * by class, not by method name, so renaming a method cannot turn a race test into a timeout. It matches
     * any wait in the store, so each caller says why its reader has only the one wait there: in these tests
     * no other thread holds the gate or the clock's lock while the reader runs.
     */
    private static boolean parkedInStore(Thread t) {
        Thread.State state = t.getState();
        if (state != Thread.State.WAITING && state != Thread.State.TIMED_WAITING && state != Thread.State.BLOCKED) {
            return false;
        }
        for (StackTraceElement frame : t.getStackTrace()) {
            if (frame.getClassName().equals(RecordStore.class.getName())) {
                return true;
            }
        }
        return false;
    }

    @Test
    @Timeout(30)
    void aReadingBeforeTheFirstReplayDoesNotHoldTheStoreTimeBelowTheFloor(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path volume) throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(10_000);
        var s = clocked(types, volume, now);
        put(s, type, cert("a", 1));
        var key = type.keyOf(cert("a", 1));
        now.set(10_500);
        assertEquals(ProtoException.NOT_FOUND, code(() -> s.get(TYPE, key, NS, "")), "hidden at 10 500, journalled");
        restart();

        now.set(1000);
        var hz = member();
        var next = new RecordStore(hz, types, journal(hz, volume, (dir, tail) -> { }), Duration.ofSeconds(5),
                new EntryLocks(), t -> {}, now::get, now::get, RecordStore.DEFAULT_CLOCK_MAX_FORWARD,
                RecordStore.DEFAULT_CLOCK_CATCH_UP_PERCENT);
        stores.add(next);
        // A watch reads the store's time before this member has replayed, starting it at the
        // wall clock, 1000. No production path does this today; startClock must not depend on that.
        next.feed().deliver(new ChangeFeed.Committed(List.of(new ChangeFeed.Change(TYPE, "k", ChangeFeed.Kind.ADD,
                NS, new byte[0], 1, 20_000))));
        next.feed().watch(TYPE, NS);
        next.catchUp();
        assertEquals(ProtoException.NOT_FOUND, code(() -> next.get(TYPE, key, NS, "")),
                "the journal's floor still holds the store's time at 10 500");
    }

    @Test
    void theClockSettingsAreValidated() {
        var hz = member();
        for (int percent : new int[] {0, -1, 101}) {
            assertThrows(IllegalArgumentException.class, () -> new RecordStore(hz, new StratumRecordTypes(),
                    new InMemoryRedoLog(), Duration.ofSeconds(5), Duration.ofHours(1), percent), "percent " + percent);
        }
        assertThrows(IllegalArgumentException.class, () -> new RecordStore(hz, new StratumRecordTypes(),
                new InMemoryRedoLog(), Duration.ofSeconds(5), Duration.ZERO, 5));
        stores.add(new RecordStore(hz, new StratumRecordTypes(), new InMemoryRedoLog(), Duration.ofSeconds(5),
                Duration.ofSeconds(1), 1));
        stores.add(new RecordStore(hz, new StratumRecordTypes(), new InMemoryRedoLog(), Duration.ofSeconds(5),
                Duration.ofSeconds(1), 100));
    }

    @Test
    @Timeout(30)
    void aHiddenRowStaysHiddenAfterARestartBehindItsDeadline(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var types = flaggedTypes(Duration.ofMillis(500));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var s = clocked(types, volume, now);
        put(s, type, cert("a", 1));
        put(s, type, cert("b", 0));
        now.set(1100);
        put(s, type, cert("c", 1));
        now.set(1500);
        assertEquals(ProtoException.NOT_FOUND, code(() -> s.get(TYPE, type.keyOf(cert("a", 1)), NS, "")),
                "a Get alone hides a, deadline 1500");
        restart();

        // Each decision waited for the journal's clock floor, so a restart with the
        // wall clock back between the stamps and the deadlines shows nothing again.
        now.set(1200);
        var between = clocked(types, volume, now);
        assertEquals(ProtoException.NOT_FOUND, code(() -> between.get(TYPE, type.keyOf(cert("a", 1)), NS, "")));
        assertEquals(1100, between.get(TYPE, type.keyOf(cert("c", 1)), NS, "").deletedAtMs, "c is inside its grace");
        now.set(1600);
        assertEquals(java.util.Set.of(cert("b", 0)), scanAll(between), "a page hides c, deadline 1600");
        long seq = between.nextSeq();
        now.set(1700);
        assertEquals(java.util.Set.of(cert("b", 0)), scanAll(between));
        assertEquals(ProtoException.NOT_FOUND, code(() -> between.get(TYPE, type.keyOf(cert("c", 1)), NS, "")));
        assertEquals(seq, between.nextSeq(), "the floor is acked past c's deadline: a later page or Get appends nothing");
        restart();

        now.set(1200);
        var next = clocked(types, volume, now);
        assertEquals(ProtoException.NOT_FOUND, code(() -> next.get(TYPE, type.keyOf(cert("a", 1)), NS, "")));
        assertEquals(ProtoException.NOT_FOUND, code(() -> next.get(TYPE, type.keyOf(cert("c", 1)), NS, "")));
        assertEquals(java.util.Set.of(cert("b", 0)), scanAll(next));
        assertEquals(ProtoException.FAILED_PRECONDITION, code(() -> put(next, type, cert("c", 0))));
    }

    @Test
    @Timeout(60)
    void aWildForwardJumpMovesTheStoreTimeOnlySoFar(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        // A bound of 10 s and a catch-up rate of 5 %; the deletions' grace is a week.
        var types = flaggedTypes(Duration.ofDays(7));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1_000_000);
        var mono = new java.util.concurrent.atomic.AtomicLong();
        var bound = Duration.ofSeconds(10);
        var s = clocked(types, volume, now::get, mono, bound, 5);
        put(s, type, cert("a", 1));
        var a = type.keyOf(cert("a", 1));
        assertEquals(1_000_000, s.get(TYPE, a, NS, "").deletedAtMs, "a new journal believes its first reading");
        // 200 s of real time fills the slack to the bound (5 % of 200 s).
        now.set(1_200_000);
        mono.set(200_000);
        put(s, type, cert("live", 0));

        now.set(1_000_000_000_000L);
        mono.set(200_100);
        put(s, type, cert("b", 1));
        assertEquals(1_210_100, s.get(TYPE, type.keyOf(cert("b", 1)), NS, "").deletedAtMs,
                "the jump moves the store's time by the elapsed time plus the bound, no further");
        mono.set(200_200);
        put(s, type, cert("c", 1));
        assertEquals(1_210_205, s.get(TYPE, type.keyOf(cert("c", 1)), NS, "").deletedAtMs,
                "then at most 5 % faster than real time");

        // A crash loop with the wild clock: a start has no slack, so restarts add nothing.
        RecordStore last = s;
        for (int i = 0; i < 5; i++) {
            restart();
            mono.set(0);
            last = clocked(types, volume, now::get, mono, bound, 5);
            put(last, type, cert("d", 1));
            assertEquals(1_210_205, last.get(TYPE, type.keyOf(cert("d", 1)), NS, "").deletedAtMs, "restart " + i);
            put(last, type, cert("d", 0));
        }

        // The wild clock lasts a day, read every 100 s: the store's time gains 5 % of it, 72 min, not a day.
        for (int i = 1; i <= 864; i++) {
            mono.set(100_000L * i);
            assertEquals(1_000_000, last.get(TYPE, a, NS, "").deletedAtMs);
        }
        put(last, type, cert("e", 1));
        assertEquals(1_210_205 + 864 * 105_000, last.get(TYPE, type.keyOf(cert("e", 1)), NS, "").deletedAtMs);

        // Corrected, and restarted: the journal's floor is where the store's time was,
        // not the wild clock, and real time overtakes it.
        long floor = 1_210_205 + 864 * 105_000;
        now.set(floor - 4_330_000);
        restart();
        mono.set(0);
        var next = clocked(types, volume, now::get, mono, bound, 5);
        put(next, type, cert("f", 1));
        assertEquals(floor, next.get(TYPE, type.keyOf(cert("f", 1)), NS, "").deletedAtMs);
        now.addAndGet(4_400_000);
        mono.set(4_400_000);
        put(next, type, cert("g", 1));
        assertEquals(floor + 70_000, next.get(TYPE, type.keyOf(cert("g", 1)), NS, "").deletedAtMs);
        assertEquals(1_000_000, next.get(TYPE, a, NS, "").deletedAtMs, "a is still inside its grace");
    }

    @Test
    @Timeout(60)
    void aStoreRestartedAfterALongDowntimeCatchesUp(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var types = flaggedTypes(Duration.ofDays(7));
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1_000_000);
        var mono = new java.util.concurrent.atomic.AtomicLong();
        var bound = Duration.ofSeconds(10);
        clocked(types, volume, now::get, mono, bound, 5);
        var a = type.keyOf(cert("a", 1));
        put(stores.get(0), type, cert("a", 1));
        restart();

        // Down for 100 s: the store starts at its floor, without slack.
        now.set(1_100_000);
        var s = clocked(types, volume, now::get, mono, bound, 5);
        var b = type.keyOf(cert("b", 1));
        put(s, type, cert("b", 1));
        assertEquals(1_000_000, s.get(TYPE, b, NS, "").deletedAtMs);
        // Read every 5 s of real time, it gains 5 % more, 250 ms a reading: 100 s behind,
        // it meets the wall clock after 400 readings, 2000 s.
        for (int i = 1; i <= 400; i++) {
            mono.set(5000L * i);
            now.set(1_100_000 + 5000L * i);
            s.get(TYPE, a, NS, "");
            if (i == 200) {
                put(s, type, cert("b", 0));
                put(s, type, cert("b", 1));
                assertEquals(2_050_000, s.get(TYPE, b, NS, "").deletedAtMs, "50 s behind the wall clock");
            }
        }
        put(s, type, cert("b", 0));
        put(s, type, cert("b", 1));
        assertEquals(3_100_000, s.get(TYPE, b, NS, "").deletedAtMs);
    }

    @Test
    void localRemoteRefusalDoesNotSequence(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume) throws Exception {
        RecordStore s = started(new LocalRedoLog(volume));
        long first = write(s, insert(cert("a", 1)));
        long next = s.nextSeq();
        var remote = ops(put(cert("b", 2))).toBuilder()
                .setDurability(Query.RecordDurability.RECORD_DURABILITY_REMOTE).build();
        assertEquals(ProtoException.FAILED_PRECONDITION, code(() -> s.apply(remote)));
        assertEquals(next, s.nextSeq());
        assertTrue(s.inSync());
        assertTrue(s.readable());
        assertNull(rows(s).get("b"));
        assertEquals(first + 1, write(s, replace(cert("a", 3), first)));
        assertEquals(next + 1, s.nextSeq());
    }

    @Test
    void localRevisionSurvivesEviction(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume) throws Exception {
        RecordStore s = started(new LocalRedoLog(volume));
        var key = StratumRecordTypes.letsEncryptCertKey("a");
        String revisionKey = RecordStore.revisionKey(new EntryId(TYPE, key));
        IMap<String, Long> revisions = s.hazelcast().getMap(RecordStore.REVISIONS_MAP);
        long first = write(s, insert(cert("a", 1)));
        assertTrue(rows(s).evict("a"));
        assertTrue(revisions.evict(revisionKey));
        assertEquals(first, s.revision(TYPE, key));
        assertNull(rows(s).get("a"), "a revision lookup must not warm the row cache");
        revisions.set(revisionKey, first + 10);
        assertEquals(first, s.revision(TYPE, key));
        assertEquals(first, s.get(TYPE, key, NS, "").revision);
        revisions.set(revisionKey, first + 10);
        long current = write(s, replace(cert("a", 2), first));
        assertEquals(current, s.revision(TYPE, key));
        write(s, delete("a"));
        revisions.set(revisionKey, current);
        assertEquals(0, s.revision(TYPE, key));
    }

    // Return a stale revision even after cache repair to expose a second map read.
    private static final class StaleRevision implements com.hazelcast.map.MapInterceptor {
        public Object interceptGet(Object value) { return 999L; }
        public void afterGet(Object value) {}
        public Object interceptPut(Object oldValue, Object newValue) { return null; }
        public void afterPut(Object value) {}
        public Object interceptRemove(Object value) { return null; }
        public void afterRemove(Object value) {}
    }

    @Test
    void localGetAndReplaceUseTheIndexedPair(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        RecordStore s = started(new LocalRedoLog(volume));
        var key = StratumRecordTypes.letsEncryptCertKey("a");
        long first = write(s, insert(cert("a", 1)));
        IMap<String, Long> revisions = s.hazelcast().getMap(RecordStore.REVISIONS_MAP);
        revisions.addInterceptor(new StaleRevision());
        assertEquals(999L, revisions.get(RecordStore.revisionKey(new EntryId(TYPE, key))));
        assertEquals(first, s.get(TYPE, key, NS, "").revision);
        assertEquals(ProtoException.ABORTED, code(() -> write(s, replace(cert("a", 2), 999))));
        assertEquals(first + 1, write(s, replace(cert("a", 2), first)));
    }

    @Test
    void failedRebuildAfterSuccessfulReadsLocksOutStaleCache(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        RecordStore s = started(new LocalRedoLog(volume));
        write(s, insert(cert("a", 1)));
        var key = StratumRecordTypes.letsEncryptCertKey("a");
        assertEquals(cert("a", 1), s.get(TYPE, key, NS, "").row);
        // A lost journal disarms the local writer. Restore its inode with a corrupt tail.
        var journal = volume.resolve(LocalRedoLog.JOURNAL);
        var moved = java.nio.file.Files.move(journal, volume.resolve("displaced"));
        assertEquals(ProtoException.UNAVAILABLE, code(() -> write(s, insert(cert("b", 2)))));
        java.nio.file.Files.move(moved, journal);
        java.nio.file.Files.writeString(volume.resolve(LocalRedoLog.JOURNAL), "broken\n",
                java.nio.file.StandardOpenOption.APPEND);
        assertEquals(ProtoException.UNAVAILABLE, code(s::catchUp));
        assertFalse(s.readable());
        assertEquals(ProtoException.UNAVAILABLE, code(() -> s.revision(TYPE, key)));
        assertEquals(ProtoException.UNAVAILABLE, code(() -> s.get(TYPE, key, NS, "")));
        assertEquals(ProtoException.UNAVAILABLE, code(() -> write(s, insert(cert("a", 2)))));
    }

    @Test
    @Timeout(30)
    void snapshotRevisionSharesThePinnedRow(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        RecordStore s = started(new LocalRedoLog(volume));
        long first = write(s, insert(cert("a", 1)));
        assertTrue(rows(s).evict("a"));
        List<LetsEncryptCert> snapshot = new ArrayList<>() {
            @Override
            public boolean add(LetsEncryptCert row) {
                boolean added = super.add(row);
                CompletableFuture.runAsync(() -> write(s, replace(cert("a", 2), first)))
                        .orTimeout(10, TimeUnit.SECONDS).join();
                return added;
            }
        };
        long revision = s.scanSnapshot(TYPE, LetsEncryptCert.class, snapshot);
        assertEquals(List.of(cert("a", 1)), snapshot);
        assertEquals(first, revision, "an update after capture must not advance the snapshot cursor");
        List<LetsEncryptCert> next = new ArrayList<>();
        assertEquals(first + 1, s.scanSnapshot(TYPE, LetsEncryptCert.class, next));
        assertEquals(List.of(cert("a", 2)), next);
        long deleted = write(s, delete("a"));
        waitFor(() -> s.feed().lastRevision(TYPE) == deleted);
        next.clear();
        assertEquals(deleted, s.scanSnapshot(TYPE, LetsEncryptCert.class, next),
                "an empty snapshot still carries the feed revision");
        assertTrue(next.isEmpty());
    }

    /**
     * A namespace-free watch's snapshot over the resident maps resumes after a revision whose every change its
     * rows hold: a change that lands after the scan has read its row is handed on by the feed, never skipped
     * (stratum#89). A store whose feed has delivered none of its rows (a replay) still puts its snapshot at or
     * past each row's own revision.
     */
    @Test
    @Timeout(30)
    void aMapSnapshotNeverResumesPastAChangeItDoesNotHold(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var types = new StratumRecordTypes();
        var type = types.byName(TYPE);
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var s = clocked(types, volume, now);
        long first = put(s, type, cert("a", 1));
        waitFor(() -> s.feed().lastRevision(TYPE) == first);
        long[] changed = new long[1];
        List<LetsEncryptCert> snapshot = new ArrayList<>() {
            @Override
            public boolean add(LetsEncryptCert row) {
                boolean added = super.add(row);
                changed[0] = CompletableFuture.supplyAsync(() -> put(s, type, cert("a", 2)))
                        .orTimeout(10, TimeUnit.SECONDS).join();
                return added;
            }
        };
        long revision = s.scanSnapshot(TYPE, LetsEncryptCert.class, snapshot);
        assertEquals(List.of(cert("a", 1)), snapshot);
        assertTrue(revision < changed[0],
                "the change after the scan read its row is handed on: snapshot " + revision + ", change " + changed[0]);

        restart();
        var replayed = clocked(types, volume, now);
        assertEquals(0, replayed.feed().lastRevision(TYPE));
        List<LetsEncryptCert> next = new ArrayList<>();
        long cursor = replayed.scanSnapshot(TYPE, LetsEncryptCert.class, next);
        assertEquals(List.of(cert("a", 2)), next);
        assertEquals(changed[0], cursor, "a replayed row's own revision");
    }

    @Test
    void generatedScansIncludeColdRowsWithoutWarmingThem(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        RecordStore s = started(new LocalRedoLog(volume));
        write(s, insert(cert("b", 2)));
        write(s, insert(cert("a", 1)));
        write(s, insert(cert("other", NS + "/team", 3)));
        write(s, insert(cert("gone", 4)));
        write(s, delete("gone"));
        assertTrue(rows(s).evict("a"));
        assertTrue(rows(s).evict("other"));
        var registry = new java.util.HashMap<String, StratumRecordMaps.Handle>();
        var plane = new StratumRecordMaps(() -> new StratumStores(s.hazelcast()), () -> s, () -> registry);
        var caller = new Caller("{\"namespace\":\"" + NS + "\",\"sub\":\"owner\"}", "");
        var handle = plane.createLetsEncryptCertQuery(caller, Query.OpenLetsEncryptCertQueryRequest.getDefaultInstance());
        assertEquals(2, plane.getLetsEncryptCertCount(caller, handle).getCount());
        var request = Query.PullLetsEncryptCertRequest.newBuilder().setQueryId(handle.getQueryId()).build();
        var page = plane.listLetsEncryptCert(caller, request, new CollectionRuntime.PageParams(10, null));
        assertEquals(List.of(cert("a", 1), cert("b", 2)), page.items);
        var watch = plane.watchLetsEncryptCert(caller, handle);
        List<LetsEncryptCert> snapshot = new ArrayList<>();
        watch.snapshot.forEachRemaining(snapshot::add);
        assertEquals(java.util.Set.copyOf(page.items), java.util.Set.copyOf(snapshot));
        assertEquals(2, snapshot.size());
        snapshot.clear();
        var changes = plane.watchLetsEncryptCertChanges(caller, Query.WatchLetsEncryptCertChangesRequest.newBuilder()
                .setNamespace(NS).build());
        changes.snapshot.forEachRemaining(snapshot::add);
        assertEquals(2, snapshot.size());
        assertEquals(java.util.Set.copyOf(page.items), java.util.Set.copyOf(snapshot));
        assertEquals(2, plane.updateLetsEncryptCertQuery(caller, Query.RefineLetsEncryptCertRequest.newBuilder()
                .setQueryId(handle.getQueryId()).build()).getSize());
        assertEquals(1, rows(s).size(), "a scan must not warm the cache");
    }

    @Test
    @Timeout(30)
    void pinnedScanSurvivesRefreshAndReleasesOnCancellation(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        RecordStore s = started(new LocalRedoLog(volume));
        s.apply(ops(insert(cert("a", 1)), insert(cert("b", 2))));
        List<LetsEncryptCert> seen = new ArrayList<>();
        long count = s.scan(TYPE, LetsEncryptCert.class, row -> true, row -> {
            seen.add(row);
            if (seen.size() == 1) {
                CompletableFuture.runAsync(() -> s.apply(ops(put(cert("a", 3)), delete("b"), insert(cert("c", 4)))))
                        .orTimeout(10, TimeUnit.SECONDS).join();
            }
        });
        assertEquals(2, count);
        assertEquals(java.util.Set.of(cert("a", 1), cert("b", 2)), java.util.Set.copyOf(seen));
        seen.clear();
        assertEquals(2, s.scan(TYPE, LetsEncryptCert.class, row -> true, seen::add));
        assertEquals(java.util.Set.of(cert("a", 3), cert("c", 4)), java.util.Set.copyOf(seen));
        try {
            assertEquals(ProtoException.CANCELLED, code(() -> s.scan(TYPE, LetsEncryptCert.class,
                    row -> true, row -> Thread.currentThread().interrupt())));
        } finally {
            Thread.interrupted();
        }
        assertEquals(2, s.scan(TYPE, LetsEncryptCert.class, row -> true, ignored -> {}));
    }

    @Test
    void mapScanPreservesCancellationAndMapsUnexpectedErrors() throws Exception {
        RecordStore s = started(new InMemoryRedoLog());
        write(s, insert(cert("a", 1)));
        try (var context = io.grpc.Context.current().withCancellation()) {
            context.cancel(null);
            context.run(() -> assertEquals(ProtoException.CANCELLED,
                    code(() -> s.scan(TYPE, LetsEncryptCert.class, row -> true, ignored -> {}))));
        }
        assertEquals(ProtoException.INTERNAL, code(() -> s.scan(TYPE, LetsEncryptCert.class, row -> {
            throw new IllegalStateException("unexpected scan failure");
        }, ignored -> {})));
    }

    static LetsEncryptCert cert(String id, long expiresAt) {
        return cert(id, NS, expiresAt);
    }

    static LetsEncryptCert cert(String id, String ns, long expiresAt) {
        return LetsEncryptCert.newBuilder()
                .setCertSetId(id)
                .setCertmagicState(CertMagicState.getDefaultInstance())
                .addHostnames(id + ".example")
                .setExpiresAt(expiresAt)
                .setNamespace(ns)
                .build();
    }

    static Query.RecordOp put(LetsEncryptCert c) {
        return Query.RecordOp.newBuilder().setPutLetsEncryptCert(
                Query.PutLetsEncryptCertRequest.newBuilder().setItem(c)).build();
    }

    static Query.RecordOp insert(LetsEncryptCert c) {
        return Query.RecordOp.newBuilder().setInsertIfAbsentLetsEncryptCert(
                Query.InsertIfAbsentLetsEncryptCertRequest.newBuilder().setItem(c)).build();
    }

    static Query.RecordOp replace(LetsEncryptCert c, long expectedRevision) {
        return Query.RecordOp.newBuilder().setReplaceIfUnchangedLetsEncryptCert(
                Query.ReplaceIfUnchangedLetsEncryptCertRequest.newBuilder().setItem(c)
                        .setExpectedRevision(expectedRevision)).build();
    }

    static Query.RecordOp replaceIfItem(LetsEncryptCert c, LetsEncryptCert expected) {
        return Query.RecordOp.newBuilder().setReplaceIfUnchangedLetsEncryptCert(
                Query.ReplaceIfUnchangedLetsEncryptCertRequest.newBuilder().setItem(c)
                        .setExpectedItem(expected)).build();
    }

    static Query.RecordOp delete(String id) {
        return Query.RecordOp.newBuilder().setDeleteLetsEncryptCert(
                Query.DeleteLetsEncryptCertRequest.newBuilder().setCertSetId(id).setNamespace(NS)).build();
    }

    static Query.RecordApplyRequest ops(Query.RecordOp... ops) {
        return Query.RecordApplyRequest.newBuilder().addAllOps(List.of(ops)).build();
    }

    static long write(RecordStore s, Query.RecordOp op) throws ProtoException {
        return s.apply(ops(op)).getResults(0).getRevision();
    }

    static int code(Runnable r) {
        return assertThrows(ProtoException.class, r::run).getCode();
    }

    private static IMap<String, LetsEncryptCert> rows(RecordStore s) {
        return s.hazelcast().getMap(TYPE);
    }

    // -----------------------------------------------------------------------
    // The write answers
    // -----------------------------------------------------------------------

    @Test
    void insertIfAbsentOnAPresentEntryIsAlreadyExists() throws Exception {
        RecordStore s = started(new InMemoryRedoLog());
        long rev = write(s, insert(cert("a", 1)));
        assertTrue(rev > 0);

        assertEquals(ProtoException.ALREADY_EXISTS, code(() -> write(s, insert(cert("a", 2)))));
        assertEquals(1, rows(s).get("a").getExpiresAt(), "the refused insert changed nothing");
    }

    @Test
    void replaceIfUnchangedAnswersChangedUnderneathAndNotFound() throws Exception {
        RecordStore s = started(new InMemoryRedoLog());
        long r1 = write(s, put(cert("a", 1)));
        long r2 = write(s, replace(cert("a", 2), r1));
        assertTrue(r2 > r1, "revisions increase");

        // The revision it read is gone: changed underneath.
        assertEquals(ProtoException.ABORTED, code(() -> write(s, replace(cert("a", 3), r1))));
        // By value: the row it expected is not the stored one.
        assertEquals(ProtoException.ABORTED, code(() -> write(s, replaceIfItem(cert("a", 3), cert("a", 1)))));
        write(s, replaceIfItem(cert("a", 4), cert("a", 2)));
        assertEquals(4, rows(s).get("a").getExpiresAt());

        assertEquals(ProtoException.NOT_FOUND, code(() -> write(s, replace(cert("nope", 1), 1))));
    }

    @Test
    void deleteOfAnAbsentEntryIsNotFound() throws Exception {
        RecordStore s = started(new InMemoryRedoLog());
        write(s, put(cert("a", 1)));
        write(s, delete("a"));
        assertNull(rows(s).get("a"));
        assertEquals(ProtoException.NOT_FOUND, code(() -> write(s, delete("a"))));
    }

    @Test
    void getAnswersTheRowAndItsRevisionAndNotFound() throws Exception {
        RecordStore s = started(new InMemoryRedoLog());
        long rev = write(s, put(cert("a", 7)));
        RecordStore.Stored got = s.get(TYPE, StratumRecordTypes.letsEncryptCertKey("a"), NS, "");
        assertEquals(7, ((LetsEncryptCert) got.row).getExpiresAt());
        assertEquals(rev, got.revision);

        assertEquals(ProtoException.NOT_FOUND,
                code(() -> s.get(TYPE, StratumRecordTypes.letsEncryptCertKey("b"), NS, "")));
        // Another namespace's entry answers as absent.
        assertEquals(ProtoException.NOT_FOUND,
                code(() -> s.get(TYPE, StratumRecordTypes.letsEncryptCertKey("a"), "/tenants/other01", "")));
    }

    @Test
    void anEntryHeldToAnotherNamespaceIsNotOverwritten() throws Exception {
        RecordStore s = started(new InMemoryRedoLog());
        write(s, put(cert("a", 1)));
        assertEquals(ProtoException.PERMISSION_DENIED,
                code(() -> write(s, put(cert("a", "/tenants/other01", 2)))));
        assertEquals(NS, rows(s).get("a").getNamespace());
    }

    @Test
    void anApplyIsAllOrNothing() throws Exception {
        InMemoryRedoLog redo = new InMemoryRedoLog();
        RecordStore s = started(redo);
        write(s, put(cert("b", 1)));
        int appended = redo.appends;

        // The second op fails its condition: the first is not written either.
        ProtoException e = assertThrows(ProtoException.class,
                () -> s.apply(ops(insert(cert("a", 1)), insert(cert("b", 2)))));
        assertEquals(ProtoException.ALREADY_EXISTS, e.getCode());
        assertTrue(e.getMessage().startsWith("op 1:"), e.getMessage());
        assertNull(rows(s).get("a"));
        assertEquals(appended, redo.appends, "a refused operation is never appended");

        Query.RecordApplyResponse ok = s.apply(ops(insert(cert("a", 1)), put(cert("b", 3))));
        assertEquals(2, ok.getResultsCount());
        assertEquals(2, redo.tail().get(redo.tail().size() - 1).getChangesCount(),
                "the whole Apply is ONE log entry");
    }

    @Test
    void anOperationNamingAnEntryTwiceIsRefused() throws Exception {
        RecordStore s = started(new InMemoryRedoLog());
        assertEquals(ProtoException.INVALID_ARGUMENT,
                code(() -> s.apply(ops(put(cert("a", 1)), put(cert("a", 2))))));
    }

    // -----------------------------------------------------------------------
    // Lock order
    // -----------------------------------------------------------------------

    @Test
    void entryLocksAreTakenInCanonicalOrderWhateverTheOpOrder() throws Exception {
        List<EntryId> taken = java.util.Collections.synchronizedList(new ArrayList<>());
        InMemoryRedoLog redo = new InMemoryRedoLog();
        RecordStore s = store(member(), redo, Duration.ofSeconds(5), new EntryLocks(taken::add));
        s.catchUp();

        s.apply(ops(put(cert("c", 1)), put(cert("a", 1)), put(cert("b", 1))));
        assertEquals(List.of("a", "b", "c"), taken.stream().map(EntryId::mapKey).toList());
    }

    @Test
    void canonicalKeyOrderIsUtf8ByteOrder() {
        // U+FFFF sorts BEFORE U+1F600 in UTF-8 (EF BF BF < F0 9F 98 80) but AFTER it
        // in UTF-16 code units (FFFF > D83D): the order is the bytes'.
        EntryId bmp = new EntryId(TYPE, StratumRecordTypes.letsEncryptCertKey("￿"));
        EntryId astral = new EntryId(TYPE, StratumRecordTypes.letsEncryptCertKey("😀"));
        assertTrue(bmp.compareTo(astral) < 0);
        // Type first, then key.
        EntryId otherType = new EntryId("a.Z", StratumRecordTypes.letsEncryptCertKey("zzz"));
        assertTrue(otherType.compareTo(bmp) < 0);
    }

    @Test
    void opposedMultiEntryWritesDoNotDeadlock() throws Exception {
        RecordStore s = started(new InMemoryRedoLog());
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<?> ab = pool.submit(() -> {
                for (int i = 0; i < 200; i++) {
                    s.apply(ops(put(cert("a", i)), put(cert("b", i))));
                }
                return null;
            });
            Future<?> ba = pool.submit(() -> {
                for (int i = 0; i < 200; i++) {
                    s.apply(ops(put(cert("b", i)), put(cert("a", i))));
                }
                return null;
            });
            ab.get(60, TimeUnit.SECONDS);
            ba.get(60, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }
    }

    // -----------------------------------------------------------------------
    // Apply after ack
    // -----------------------------------------------------------------------

    @Test
    void aWriteIsInvisibleUntilTheRedoAcksIt() throws Exception {
        InMemoryRedoLog redo = new InMemoryRedoLog();
        RecordStore s = started(redo);
        Iterator<ChangeFeed.Change> watch = s.feed().watch(TYPE, null);
        redo.holdAcks(true);

        CompletableFuture<Long> w = CompletableFuture.supplyAsync(() -> write(s, put(cert("a", 1))));
        waitFor(() -> redo.tail().size() == 1);

        // In the log, not acked: not in the maps, not in the feed.
        assertNull(rows(s).get("a"));
        assertFalse(w.isDone());
        assertEquals(0, s.feed().lastRevision(TYPE));

        redo.releaseAcks();
        long rev = w.get(10, TimeUnit.SECONDS);
        assertEquals(1, rows(s).get("a").getExpiresAt());
        ChangeFeed.Change c = watch.next();
        assertEquals(rev, c.revision);
        assertEquals(ChangeFeed.Kind.ADD, c.kind);
    }

    @Test
    @Timeout(45)
    void interruptedCommitWaiterRetiresItsTicketAndReplayKeepsTheAckedWrites() throws Exception {
        InMemoryRedoLog redo = new InMemoryRedoLog();
        RecordStore s = store(member(), redo, Duration.ofSeconds(15));
        s.catchUp();
        redo.holdAcks(true);
        ExecutorService writers = Executors.newFixedThreadPool(2);
        FutureTask<Long> middle = new FutureTask<>(() -> {
            long revision = write(s, put(cert("b", 2)));
            assertTrue(Thread.currentThread().isInterrupted(), "restore interruption before returning");
            return revision;
        });
        Thread waiter = new Thread(middle);
        try {
            Future<Long> first = writers.submit(() -> write(s, put(cert("a", 1))));
            waitFor(() -> redo.tail().size() == 1);
            // Only the first ack is held. The second writer waits for its turn after its ack.
            redo.holdAcks(false);
            waiter.start();
            waitFor(() -> redo.tail().size() == 2 && waiter.getState() == Thread.State.WAITING);
            waiter.interrupt();
            Future<Long> third = writers.submit(() -> write(s, put(cert("c", 3))));
            waitFor(() -> redo.tail().size() == 3);
            assertFalse(third.isDone());
            redo.releaseAcks();
            long rev = first.get(5, TimeUnit.SECONDS);
            assertEquals(rev + 1, middle.get(5, TimeUnit.SECONDS));
            assertEquals(rev + 2, third.get(5, TimeUnit.SECONDS));
            assertEquals(rev + 1, s.get(TYPE, StratumRecordTypes.letsEncryptCertKey("b"), NS, "").revision);
            s.shutdown();
            members.get(0).shutdown();
            RecordStore replayed = started(redo);
            assertEquals(List.of(cert("a", 1), cert("b", 2), cert("c", 3)),
                    List.of(rows(replayed).get("a"), rows(replayed).get("b"), rows(replayed).get("c")));
        } finally {
            redo.releaseAcks();
            waiter.interrupt();
            writers.shutdownNow();
        }
    }

    @Test
    @Timeout(30)
    void interruptedOrCancelledAckLeavesTheWriteForReplay() throws Exception {
        InMemoryRedoLog redo = new InMemoryRedoLog();
        RecordStore s = store(member(), redo, Duration.ofSeconds(15));
        s.catchUp();
        redo.holdAcks(true);
        for (String id : List.of("interrupt", "cancel")) {
            int before = redo.tail().size();
            FutureTask<Boolean> result = new FutureTask<>(() -> {
                assertEquals(ProtoException.UNAVAILABLE, code(() -> write(s, put(cert(id, 1)))));
                return Thread.currentThread().isInterrupted();
            });
            Thread writer = new Thread(result);
            writer.start();
            waitFor(() -> redo.tail().size() > before);
            if (id.equals("interrupt")) {
                writer.interrupt();
            } else {
                redo.cancelHeldAck();
            }
            assertEquals(id.equals("interrupt"), result.get(5, TimeUnit.SECONDS));
            assertFalse(s.inSync());
            assertNull(rows(s).get(id));
            s.catchUp();
            assertEquals(cert(id, 1), rows(s).get(id));
        }
    }

    @Test
    void aWriteTheRedoNeverAcksIsRefusedAndAppliedOnlyByTheNextReplay() throws Exception {
        InMemoryRedoLog redo = new InMemoryRedoLog();
        RecordStore s = store(member(), redo, Duration.ofMillis(300));
        s.catchUp();
        redo.holdAcks(true);

        assertEquals(ProtoException.UNAVAILABLE, code(() -> write(s, put(cert("a", 1)))));
        assertNull(rows(s).get("a"), "an unacked write is not applied");
        assertFalse(s.inSync(), "the store lost its place in the log");

        // It is in the log, though: the log is the database, and the next write's
        // replay applies it before writing.
        redo.holdAcks(false);
        write(s, put(cert("b", 1)));
        assertEquals(1, rows(s).get("a").getExpiresAt());
        assertEquals(2, redo.lastSeq());
    }

    // -----------------------------------------------------------------------
    // Refusal while the redo is unreachable
    // -----------------------------------------------------------------------

    @Test
    void writesAreRefusedWhileTheRedoIsUnreachable() throws Exception {
        InMemoryRedoLog redo = new InMemoryRedoLog();
        RecordStore s = started(redo);
        Iterator<ChangeFeed.Change> watch = s.feed().watch(TYPE, null);
        redo.setReachable(false);

        assertEquals(ProtoException.UNAVAILABLE, code(() -> write(s, put(cert("a", 1)))));
        assertEquals(ProtoException.UNAVAILABLE, code(() -> write(s, put(cert("a", 1)))),
                "still refused: the replay before the write cannot reach the redo either");
        assertNull(rows(s).get("a"));
        assertEquals(0, redo.lastSeq());

        redo.setReachable(true);
        long rev = write(s, put(cert("a", 2)));
        assertEquals(rev, watch.next().revision, "the first change a watcher sees is the acked one");
        assertEquals(1, redo.lastSeq());
    }

    @Test
    void remoteIsRefusedWhileTheRedoHasNoSecondSite() throws Exception {
        RecordStore s = started(new InMemoryRedoLog());
        Query.RecordApplyRequest remote = ops(put(cert("a", 1))).toBuilder()
                .setDurability(Query.RecordDurability.RECORD_DURABILITY_REMOTE).build();
        assertEquals(ProtoException.FAILED_PRECONDITION, code(() -> s.apply(remote)));
        assertNull(rows(s).get("a"));
    }

    @Test
    void readsAndWritesAreRefusedUntilTheStoreHasReplayed() throws Exception {
        InMemoryRedoLog redo = new InMemoryRedoLog();
        redo.setReachable(false);
        RecordStore s = store(member(), redo, Duration.ofSeconds(5));
        assertThrows(ProtoException.class, s::catchUp);

        assertFalse(s.readable());
        assertEquals(ProtoException.UNAVAILABLE, code(s::requireReadable));
        assertEquals(ProtoException.UNAVAILABLE, code(() -> write(s, put(cert("a", 1)))));
    }

    // -----------------------------------------------------------------------
    // Replay at start
    // -----------------------------------------------------------------------

    private static RedoChange putChange(LetsEncryptCert c, long revision) {
        return RedoChange.newBuilder().setRecordType(TYPE)
                .setKey(StratumRecordTypes.letsEncryptCertKey(c.getCertSetId()))
                .setOp(RedoOp.REDO_OP_PUT).setValue(c.toByteString()).setRevision(revision).build();
    }

    static RedoChange deleteChange(String id, long revision) {
        return RedoChange.newBuilder().setRecordType(TYPE)
                .setKey(StratumRecordTypes.letsEncryptCertKey(id))
                .setOp(RedoOp.REDO_OP_DELETE).setRevision(revision).build();
    }

    @Test
    void startReplaysTheSnapshotThenTheTail() throws Exception {
        InMemoryRedoLog redo = new InMemoryRedoLog();
        redo.seedSnapshot(10, putChange(cert("a", 1), 4), putChange(cert("b", 1), 9));
        redo.seedTail(11, putChange(cert("a", 2), 11));
        redo.seedTail(12, deleteChange("b", 12), putChange(cert("c", 3), 13));

        RecordStore s = store(member(), redo, Duration.ofSeconds(5));
        assertFalse(s.readable());
        s.catchUp();

        assertTrue(s.readable());
        assertEquals(2, rows(s).get("a").getExpiresAt());
        assertNull(rows(s).get("b"));
        assertEquals(3, rows(s).get("c").getExpiresAt());
        assertEquals(11, s.get(TYPE, StratumRecordTypes.letsEncryptCertKey("a"), NS, "").revision,
                "a replay restores revisions exactly");

        // The store continues the log where it ends, with higher revisions.
        assertEquals(13, s.nextSeq());
        long rev = write(s, put(cert("d", 1)));
        assertTrue(rev > 13);
        assertEquals(13, redo.lastSeq());
    }

    @Test
    void aRestartedStoreHoldsEveryAckedWrite() throws Exception {
        InMemoryRedoLog redo = new InMemoryRedoLog();
        RecordStore first = started(redo);
        write(first, put(cert("a", 1)));
        long rev = write(first, put(cert("b", 2)));
        write(first, delete("a"));
        first.shutdown();
        members.get(0).shutdown();

        // A full restart: a new cluster, nothing in memory, the same log.
        RecordStore second = store(member(), redo, Duration.ofSeconds(5));
        second.catchUp();
        assertNull(rows(second).get("a"));
        assertEquals(2, rows(second).get("b").getExpiresAt());
        assertEquals(rev, second.get(TYPE, StratumRecordTypes.letsEncryptCertKey("b"), NS, "").revision);
    }

    // -----------------------------------------------------------------------
    // The sequencer
    // -----------------------------------------------------------------------

    @Test
    void anotherMemberForwardsItsWritesAndReadsToTheSequencer() throws Exception {
        InMemoryRedoLog redo = new InMemoryRedoLog();
        RecordStore sequencer = started(redo);
        RecordStore other = store(member(), redo, Duration.ofSeconds(5));
        waitFor(() -> members.get(1).getCluster().getMembers().size() == 2);
        assertFalse(other.isSequencer());

        long rev = write(other, insert(cert("a", 1)));
        assertEquals(ProtoException.ALREADY_EXISTS, code(() -> write(other, insert(cert("a", 2)))));
        assertEquals(rev, other.get(TYPE, StratumRecordTypes.letsEncryptCertKey("a"), NS, "").revision);
        assertEquals(1, redo.lastSeq(), "one writer of the log");
        assertTrue(other.readable());
        assertEquals(1, rows(sequencer).get("a").getExpiresAt());
    }

    @Test
    void sliceWritesForwardTheirTraceIdsAndConditionsToTheSequencer() throws Exception {
        InMemoryRedoLog redo = new InMemoryRedoLog();
        started(redo);
        RecordStore other = store(member(), redo, Duration.ofSeconds(5));
        waitFor(() -> members.get(1).getCluster().getMembers().size() == 2);
        assertFalse(other.isSequencer());

        TenantSliceWriter writer = new TenantSliceWriter(() -> other);
        var item = Configpush.TenantSliceRecord.newBuilder().setSliceField(1).build();
        String createTrace = "Qm3xV7pLz9KwR2tYbN8sD4";
        String updateTrace = "s8YP3dXS0vLhWGTrB9F6Ag";
        String deleteTrace = "R7D9Zkbp2qW0UjcJsQ5xHg";
        var create = Configpush.CreateTenantSliceRecordRequest.newBuilder()
                .setItem(item).setTargetTenant("acme0001").setTraceId(createTrace).build();
        writer.createTenantSliceRecord(null, create);
        assertEquals(ProtoException.ALREADY_EXISTS, code(() -> writer.createTenantSliceRecord(null, create)));
        writer.updateTenantSliceRecord(null, Configpush.UpdateTenantSliceRecordRequest.newBuilder()
                .setItem(item).setTargetTenant("acme0001").setTraceId(updateTrace).build());
        writer.deleteTenantSliceRecord(null, Configpush.DeleteTenantSliceRecordRequest.newBuilder()
                .setSliceField(1).setTargetTenant("acme0001").setTraceId(deleteTrace).build());
        assertEquals(List.of(createTrace, updateTrace, deleteTrace), redo.appendTraces());
    }

    /** The forward of a Get is caused by it, so it carries the Get's trace_id to the sequencer. */
    @Test
    void aForwardedGetCarriesItsTraceIdToTheSequencer() throws Exception {
        InMemoryRedoLog redo = new InMemoryRedoLog();
        List<String> traces = java.util.Collections.synchronizedList(new ArrayList<>());
        RecordStore sequencer = store(member(), redo, traces::add);
        sequencer.catchUp();
        RecordStore other = store(member(), redo, Duration.ofSeconds(5));
        waitFor(() -> members.get(1).getCluster().getMembers().size() == 2);
        assertFalse(other.isSequencer());
        write(sequencer, put(cert("a", 1)));
        traces.clear();

        other.get(TYPE, StratumRecordTypes.letsEncryptCertKey("a"), NS, "t-1");
        assertEquals(List.of("t-1"), traces);
    }

    /** The forward of an Apply is the request itself, trace_id included. */
    @Test
    void aForwardedApplyCarriesItsTraceIdToTheSequencer() throws Exception {
        InMemoryRedoLog redo = new InMemoryRedoLog();
        List<String> traces = java.util.Collections.synchronizedList(new ArrayList<>());
        RecordStore sequencer = store(member(), redo, traces::add);
        sequencer.catchUp();
        RecordStore other = store(member(), redo, Duration.ofSeconds(5));
        waitFor(() -> members.get(1).getCluster().getMembers().size() == 2);
        assertFalse(other.isSequencer());

        other.apply(ops(put(cert("a", 1))).toBuilder().setTraceId("t-1").build());
        assertEquals(List.of("t-1"), traces);
    }

    // -----------------------------------------------------------------------
    // Trace propagation (tacplus-dev/looper#51): a write's redo calls carry its trace_id
    // -----------------------------------------------------------------------

    /** A write's Append is caused by it, so it carries the write's trace_id. */
    @Test
    void aWritesAppendCarriesItsTraceId() throws Exception {
        InMemoryRedoLog redo = new InMemoryRedoLog();
        RecordStore s = started(redo);

        s.apply(ops(put(cert("a", 1))).toBuilder().setTraceId("t-1").build());
        assertEquals(List.of("t-1"), redo.appendTraces());
    }

    /** An Apply of several ops is one Append, carrying the Apply's trace_id. */
    @Test
    void anApplysAppendCarriesItsTraceId() throws Exception {
        InMemoryRedoLog redo = new InMemoryRedoLog();
        RecordStore s = started(redo);

        s.apply(ops(put(cert("a", 1)), put(cert("b", 1)), insert(cert("c", 1))).toBuilder()
                .setTraceId("t-1").build());
        assertEquals(List.of("t-1"), redo.appendTraces());
    }

    /**
     * A write that finds the store out of sync replays inline, for that write: the
     * Replay carries its trace_id. The keeper's replay ({@link RecordStore#catchUp()},
     * background work) and a start's carry none.
     */
    @Test
    void anInlineCatchUpCarriesTheWritesTraceIdAndTheKeepersNone() throws Exception {
        InMemoryRedoLog redo = new InMemoryRedoLog();
        RecordStore s = store(member(), redo, Duration.ofMillis(300));
        s.catchUp();
        assertEquals(List.of(""), redo.replayTraces(), "a start's replay is caused by no request");

        // An unacked write loses the store its place: the next write replays first.
        redo.holdAcks(true);
        code(() -> s.apply(ops(put(cert("a", 1))).toBuilder().setTraceId("t-0").build()));
        redo.holdAcks(false);
        s.apply(ops(put(cert("b", 1))).toBuilder().setTraceId("t-1").build());
        assertEquals(List.of("", "t-1"), redo.replayTraces());
        assertEquals(List.of("t-0", "t-1"), redo.appendTraces());

        // Out of sync again; this time the keeper replays, for no request.
        redo.holdAcks(true);
        code(() -> s.apply(ops(put(cert("c", 1))).toBuilder().setTraceId("t-2").build()));
        redo.holdAcks(false);
        s.catchUp();
        assertEquals(List.of("", "t-1", ""), redo.replayTraces());
    }

    @Test
    void theNextSequencerReplaysTheTailItsPredecessorNeverApplied() throws Exception {
        InMemoryRedoLog redo = new InMemoryRedoLog();
        RecordStore first = started(redo);
        RecordStore second = store(member(), redo, Duration.ofSeconds(5));
        waitFor(() -> members.get(1).getCluster().getMembers().size() == 2);
        write(first, put(cert("a", 1)));

        // An append the old sequencer made and never applied.
        redo.seedTail(2, putChange(cert("z", 9), 100));
        first.shutdown();
        members.get(0).shutdown();
        waitFor(second::isSequencer);

        write(second, put(cert("b", 1)));
        assertEquals(9, rows(second).get("z").getExpiresAt());
        assertEquals(1, rows(second).get("a").getExpiresAt());
        assertEquals(3, redo.lastSeq());
        assertTrue(write(second, put(cert("c", 1))) > 100, "revisions stay above everything in the log");
    }

    // -----------------------------------------------------------------------
    // Watch
    // -----------------------------------------------------------------------

    @Test
    void watchDeliversOnlyAckedWritesInRevisionOrder() throws Exception {
        InMemoryRedoLog redo = new InMemoryRedoLog();
        RecordStore s = started(redo);
        Iterator<ChangeFeed.Change> watch = s.feed().watch(TYPE, NS);

        long r1 = write(s, put(cert("a", 1)));
        redo.setReachable(false);
        code(() -> write(s, put(cert("b", 1))));           // refused: never seen
        redo.setReachable(true);
        code(() -> write(s, insert(cert("a", 2))));        // refused by its condition
        write(s, put(cert("x", "/tenants/other01", 1)));    // another namespace
        long r2 = write(s, put(cert("a", 3)));
        long r3 = write(s, delete("a"));

        ChangeFeed.Change c1 = watch.next();
        ChangeFeed.Change c2 = watch.next();
        ChangeFeed.Change c3 = watch.next();
        assertEquals(List.of(r1, r2, r3), List.of(c1.revision, c2.revision, c3.revision));
        assertEquals(List.of(ChangeFeed.Kind.ADD, ChangeFeed.Kind.MODIFY, ChangeFeed.Kind.DELETE),
                List.of(c1.kind, c2.kind, c3.kind));
        assertEquals(3, LetsEncryptCert.parseFrom(c3.row).getExpiresAt(), "a delete carries the deleted row");
    }

    @Test
    void aWatcherOnAnotherMemberSeesTheSequencersCommits() throws Exception {
        InMemoryRedoLog redo = new InMemoryRedoLog();
        RecordStore sequencer = started(redo);
        RecordStore other = store(member(), redo, Duration.ofSeconds(5));
        waitFor(() -> members.get(1).getCluster().getMembers().size() == 2);
        Iterator<ChangeFeed.Change> watch = other.feed().watch(TYPE, null);

        long rev = write(sequencer, put(cert("a", 1)));
        CompletableFuture<ChangeFeed.Change> next = CompletableFuture.supplyAsync(watch::next);
        assertEquals(rev, next.get(10, TimeUnit.SECONDS).revision);
    }

    private static void waitFor(java.util.function.BooleanSupplier cond) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 30_000;
        while (!cond.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("condition not reached in 30s");
            }
            Thread.sleep(20);
        }
    }

    @Test
    @Timeout(30)
    void coldReplayCannotSkipADelete(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var first = started(new LocalRedoLog(volume));
        write(first, insert(cert("a", 1)));
        long revision = write(first, insert(cert("b", 2)));
        first.shutdown();
        members.get(0).shutdown();

        var reopened = new LocalRedoLog(volume);
        var s = started(reopened);
        // The first write after a cold start raises the durable floor, as it
        // does ahead of every operation a real sequencer can leave unapplied.
        var watch = s.feed().watch(TYPE, NS);
        long live = write(s, put(cert("b", 2)));
        assertTrue(live > revision + RecordStore.REVISION_FLOOR_STEP);
        assertEquals(live, watch.next().revision);
        assertTrue(rows(s).evict("a"));
        assertTrue(rows(s).evict("b"));
        var snapshot = new ArrayList<LetsEncryptCert>();
        long cursor = s.watchRevision(TYPE, 0, () -> s.scanSnapshot(TYPE, LetsEncryptCert.class, snapshot));
        assertEquals(live, cursor);
        assertEquals(2, snapshot.size());
        assertTrue(snapshot.containsAll(List.of(cert("a", 1), cert("b", 2))));
        assertTrue(rows(s).isEmpty());

        // A forced but unapplied operation. The deleted row is absent from the
        // cache, so the log key alone cannot identify its watch namespace.
        var local = new StratumRecordTypes().byName(TYPE).durability();
        reopened.append(RedoAppend.newBuilder().setDurability(local).setSeq(s.nextSeq())
                .addChanges(deleteChange("a", live + 1))
                .addChanges(putChange(cert("b", 3), live + 2)).build()).join();
        assertEquals(ProtoException.UNAVAILABLE, code(() -> write(s, put(cert("c", 4)))));
        s.catchUp();
        var ended = assertThrows(io.grpc.StatusRuntimeException.class, watch::next);
        assertEquals(io.grpc.Status.Code.UNAVAILABLE, ended.getStatus().getCode());
        // The snapshot cursor predates the applied delete: resuming from it must relist.
        assertEquals(ProtoException.OUT_OF_RANGE, code(() -> s.watchRevision(TYPE, cursor, () -> 0)));
        assertTrue(rows(s).evict("b"));
        snapshot.clear();
        assertEquals(live + 2, s.scanSnapshot(TYPE, LetsEncryptCert.class, snapshot));
        assertEquals(List.of(cert("b", 3)), snapshot);
        assertTrue(rows(s).isEmpty());
    }

    @Test
    void missingRevisionKeepsTheMapDiagnostic() throws Exception {
        RecordStore s = started(new InMemoryRedoLog());
        long first = write(s, insert(cert("a", 1)));
        var key = StratumRecordTypes.letsEncryptCertKey("a");
        s.hazelcast().getMap(RecordStore.REVISIONS_MAP).delete(RecordStore.revisionKey(new EntryId(TYPE, key)));
        ProtoException failure = assertThrows(ProtoException.class, () -> write(s, replace(cert("a", 2), first)));
        assertEquals(ProtoException.ABORTED, failure.getCode());
        assertTrue(failure.getMessage().contains("revision null, expected " + first), failure.getMessage());
    }
}
