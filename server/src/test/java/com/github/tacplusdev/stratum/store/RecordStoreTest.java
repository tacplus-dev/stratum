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

import com.github.tacplusdev.stratum.StratumRecordMaps;
import com.github.tacplusdev.stratum.StratumRecordTypes;
import com.github.tacplusdev.stratum.StratumStores;
import com.github.tacplusdev.stratum.model.chassis.collection.CollectionRuntime;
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

    @AfterEach
    void down() {
        stores.forEach(RecordStore::shutdown);
        members.forEach(HazelcastInstance::shutdown);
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
        assertEquals(ProtoException.OUT_OF_RANGE, code(() -> recovered.watchRevision(reserved, () -> 0)));
        long fresh = recovered.watchRevision(0, () -> 0);
        assertTrue(fresh > reserved);
        assertEquals(fresh, recovered.watchRevision(fresh, () -> 0));

        // Replay the same durable content after a failed append. A warm
        // catch-up must not issue a cursor a cold restart could then reuse.
        failAppendAndReplay(recovered, volume);
        long warm = recovered.watchRevision(0, () -> 0);
        recovered.shutdown();
        members.get(1).shutdown();

        var cold = started(new LocalRedoLog(volume));
        assertEquals(warm, cold.watchRevision(warm, () -> 0));
        assertTrue(write(cold, put(cert("a", 2))) > warm);
        assertEquals(fresh, warm);
    }

    @Test
    void warmRecoveryMarkerMustExpireWhenMemoryRowsCanDisappear(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path volume) throws Exception {
        var first = started(new LocalRedoLog(volume));
        long revision = write(first, insert(cert("a", 1)));
        failAppendAndReplay(first, volume);
        long warm = first.watchRevision(0, () -> 0);
        assertTrue(warm >= revision);
        first.shutdown();
        members.get(0).shutdown();

        // Warm snapshots can include unlogged rows. After losing the maps,
        // even an unchanged journal cannot prove that snapshot still holds.
        var cold = started(new LocalRedoLog(volume));
        assertEquals(ProtoException.OUT_OF_RANGE, code(() -> cold.watchRevision(warm, () -> 0)));
        assertTrue(cold.watchRevision(0, () -> 0) > warm);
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
    void priorDeletionWithoutStampRemainsUnknownUntilRestored(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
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
        var s = new RecordStore(member(), types, log, Duration.ofSeconds(5), new EntryLocks(), t -> {}, now::get);
        stores.add(s);
        s.catchUp();
        assertEquals(0, s.get(TYPE, key, NS, "").deletedAtMs);
        var edit = WriteOp.put(flagged, cert("old", 1), flagged.durability());
        s.write(edit, "");
        assertEquals(0, s.get(TYPE, key, NS, "").deletedAtMs, "an edit must not invent the first deletion time");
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
        var s = new RecordStore(member(), types, log, Duration.ofSeconds(5), new EntryLocks(), t -> {}, now::get);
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
        // fails. A retry must recover that first transition before stamping.
        var blocker = java.nio.file.Files.createFile(volume.resolve("index"));
        assertEquals(ProtoException.UNAVAILABLE, code(() -> s.write(put, "")));
        java.nio.file.Files.delete(blocker);
        now.set(2000);
        s.write(put, "");
        assertEquals(1000, s.get(TYPE, key, NS, "").deletedAtMs);
        assertTrue(rows(s).evict("a"));
        s.write(put, "");
        s.write(WriteOp.put(flagged, cert("a", 1), flagged.durability()), "");
        assertEquals(1000, s.get(TYPE, key, NS, "").deletedAtMs);
        s.shutdown();
        members.get(0).shutdown();

        var reopened = new LocalRedoLog(volume);
        var next = new RecordStore(member(), types, reopened, Duration.ofSeconds(5), new EntryLocks(), t -> {}, now::get);
        stores.add(next);
        next.catchUp();
        assertEquals(1000, next.get(TYPE, key, NS, "").deletedAtMs);
        next.write(put, "");
        assertEquals(1000, next.get(TYPE, key, NS, "").deletedAtMs);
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

    private RecordStore clocked(RecordTypes types, java.nio.file.Path volume, java.util.concurrent.atomic.AtomicLong now)
            throws Exception {
        var s = new RecordStore(member(), types, new LocalRedoLog(volume), Duration.ofSeconds(5), new EntryLocks(),
                t -> {}, now::get);
        stores.add(s);
        s.catchUp();
        return s;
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
        assertTrue(rows(s).evict("a"));
        assertEquals(ProtoException.NOT_FOUND, code(() -> s.get(TYPE, key, NS, "")), "a cold read too");
        now.set(1_000_000);
        assertEquals(0, s.get(TYPE, type.keyOf(cert("live", 0)), NS, "").deletedAtMs, "an unflagged row never expires");
        s.shutdown();
        members.get(0).shutdown();

        // The deadline comes from the journalled stamp, not from this store's lifetime.
        // The step back from 1,000,000 to 1500 is accepted only because the floor is in
        // memory: a clock between the stamp and the deadline after a restart would show
        // the hidden row again. The journal-backed floor (later #89 work) closes that.
        now.set(1500);
        var next = clocked(types, volume, now);
        assertEquals(ProtoException.NOT_FOUND, code(() -> next.get(TYPE, key, NS, "")));
    }

    @Test
    void getKeepsADeletionWithoutGraceOrStamp(@org.junit.jupiter.api.io.TempDir java.nio.file.Path volume)
            throws Exception {
        var plain = flaggedTypes(null).byName(TYPE);
        var old = cert("old", 1);
        try (var journal = new LocalRedoLog(volume)) {
            journal.replay("", ignored -> {});
            journal.append(RedoAppend.newBuilder().setSeq(1).setDurability(plain.durability())
                    .addChanges(putChange(old, 1)).build()).join();
        }
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        var s = clocked(flaggedTypes(null), volume, now);
        s.write(WriteOp.put(plain, cert("a", 1), plain.durability()), "");
        now.set(1_000_000);
        assertEquals(1000, s.get(TYPE, plain.keyOf(cert("a", 1)), NS, "").deletedAtMs, "no grace, no expiry");
        s.shutdown();
        members.get(0).shutdown();

        var graced = clocked(flaggedTypes(Duration.ofMillis(500)), volume, now);
        assertEquals(0, graced.get(TYPE, plain.keyOf(old), NS, "").deletedAtMs,
                "an unstamped deletion is unknown, never expired");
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
        s.shutdown();
        members.get(0).shutdown();

        // The floor is in memory: after a restart, a clock behind the stamp is
        // inside the grace (the journal-backed floor is later #89 work).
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
        var s = clocked(types, volume, now);
        var stored = s.get(TYPE, type.keyOf(a), NS, "");
        assertEquals(1, stored.revision);
        assertEquals(1000, stored.deletedAtMs);
        assertEquals(ProtoException.NOT_FOUND, code(() -> s.get(TYPE, type.keyOf(ghost), NS, "")));
        assertEquals(1, s.rowCount());
        now.set(1500);
        assertEquals(ProtoException.NOT_FOUND, code(() -> s.get(TYPE, type.keyOf(a), NS, "")));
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
        long cursor = s.watchRevision(0, () -> s.scanSnapshot(TYPE, LetsEncryptCert.class, snapshot));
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
        assertEquals(ProtoException.OUT_OF_RANGE, code(() -> s.watchRevision(cursor, () -> 0)));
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
