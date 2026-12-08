// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.store;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;

import com.github.tacplusdev.stratum.StratumRecordTypes;
import com.github.tacplusdev.stratum.hazelcast.MemberNetwork;
import com.github.tacplusdev.stratum.hazelcast.StratumMapConfig;
import com.github.tacplusdev.stratum.model.types.services.letsencrypt.Letsencrypt.LetsEncryptCert;
import com.github.tacplusdev.stratum.model.types.sys.errors.ProtoException;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoChange;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoReplayEntry;
import com.github.tacplusdev.stratum.model.types.sys.spec.Spec.Durability;
import com.github.tacplusdev.stratum.model.types.vservices.query.Query;

/**
 * The next revision exceeds every revision the store ever issued for the
 * tenant, however it came up (stratum#82): after a compaction folded a deleted
 * entry's revision away, and after a full restart lost a MEMORY write's.
 * Each start here is a full restart: a new cluster, nothing in memory, the
 * same log.
 */
class CompactedRevisionTest {

    private static final String TYPE = "letsencrypt.LetsEncryptCert";

    private final List<HazelcastInstance> members = new ArrayList<>();
    private final List<RecordStore> stores = new ArrayList<>();

    @AfterEach
    void down() {
        stores.forEach(RecordStore::shutdown);
        members.forEach(HazelcastInstance::shutdown);
    }

    /** A replayed store of one member of a new cluster over {@code redo}. */
    private RecordStore start(RedoLog redo, RecordTypes types) throws ProtoException {
        Config cfg = StratumMapConfig.build("acme0001", MemberNetwork.alone(new InetSocketAddress("127.0.0.1", 5701)), 1, null);
        cfg.setClusterName("revision-test-" + UUID.randomUUID());
        cfg.getNetworkConfig().getMemberAddressProviderConfig().setEnabled(false);
        cfg.getNetworkConfig().setPort(5801).setPortAutoIncrement(true);
        HazelcastInstance hz = Hazelcast.newHazelcastInstance(cfg);
        members.add(hz);
        RecordStore s = new RecordStore(hz, types, redo, Duration.ofSeconds(5));
        stores.add(s);
        s.catchUp();
        return s;
    }

    private void stop(RecordStore s) {
        s.shutdown();
        s.hazelcast().shutdown();
    }

    private static long highest(Query.RecordApplyResponse r) {
        long max = 0;
        for (Query.RecordWriteResult w : r.getResultsList()) {
            max = Math.max(max, w.getRevision());
        }
        return max;
    }

    @Test
    void revisionDoesNotGoBackAfterCompactionAndRestart() throws Exception {
        InMemoryRedoLog redo = new InMemoryRedoLog();
        RecordStore first = start(redo, new StratumRecordTypes());
        long issued = highest(first.apply(RecordStoreTest.ops(
                RecordStoreTest.put(RecordStoreTest.cert("live", 1)),
                RecordStoreTest.put(RecordStoreTest.cert("gone", 1)))));
        // The highest revision ever issued is the delete's, on an entry no longer live.
        issued = Math.max(issued, RecordStoreTest.write(first, RecordStoreTest.delete("gone")));
        stop(first);

        // The snapshot now holds only "live": the delete and its revision are folded away.
        redo.compact(redo.lastSeq());
        assertTrue(redo.tail().isEmpty());

        RecordStore second = start(redo, new StratumRecordTypes());
        assertNull(second.hazelcast().getMap(TYPE).get("gone"));
        long revision = RecordStoreTest.write(second, RecordStoreTest.put(RecordStoreTest.cert("new", 2)));
        assertTrue(revision > issued, "new revision must exceed every revision issued before, "
                + issued + ", got " + revision);
    }

    @Test
    void aMemoryWritesRevisionIsNotReusedAfterAFullRestart() throws Exception {
        InMemoryRedoLog redo = new InMemoryRedoLog();
        RecordStore first = start(redo, new MemoryCerts());
        long issued = 0;
        for (int i = 0; i < 3; i++) {
            issued = Math.max(issued, RecordStoreTest.write(first, RecordStoreTest.put(RecordStoreTest.cert("m" + i, i))));
        }
        for (RedoReplayEntry e : redo.tail()) {
            for (RedoChange c : e.getChangesList()) {
                assertFalse(c.getRecordType().equals(TYPE), "a MEMORY write's row is never in the log");
            }
        }
        stop(first);

        // A full restart loses the MEMORY rows by definition, not their revisions' place.
        RecordStore second = start(redo, new MemoryCerts());
        assertEquals(0, second.rowCount());
        long revision = RecordStoreTest.write(second, RecordStoreTest.put(RecordStoreTest.cert("m0", 9)));
        assertTrue(revision > issued, "new revision must exceed every revision issued before, "
                + issued + ", got " + revision);
    }

    /** The generated record types, with letsencrypt.LetsEncryptCert held at MEMORY. */
    private static final class MemoryCerts implements RecordTypes {
        private final StratumRecordTypes generated = new StratumRecordTypes();
        private final RecordType cert;
        private final List<RecordType> all = new ArrayList<>();

        MemoryCerts() {
            RecordType t = generated.byName(TYPE);
            cert = new RecordType(TYPE, Durability.DURABILITY_MEMORY, LetsEncryptCert.parser(), t::keyOf, t::namespaceOf);
            for (RecordType g : generated.all()) {
                all.add(g.fullName().equals(TYPE) ? cert : g);
            }
        }

        @Override
        public List<RecordType> all() { return all; }

        @Override
        public RecordType byName(String fullName) {
            return TYPE.equals(fullName) ? cert : generated.byName(fullName);
        }

        @Override
        public WriteOp decode(Query.RecordOp op) throws ProtoException {
            WriteOp w = generated.decode(op);
            if (w.type.fullName().equals(TYPE) && w.kind == WriteOp.Kind.PUT) {
                return WriteOp.put(cert, w.item, w.durability);
            }
            return w;
        }
    }
}
