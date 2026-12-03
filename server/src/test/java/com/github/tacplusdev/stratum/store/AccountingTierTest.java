// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.store;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;

import com.github.tacplusdev.stratum.StratumRecordTypes;
import com.github.tacplusdev.stratum.hazelcast.MemberNetwork;
import com.github.tacplusdev.stratum.hazelcast.StratumMapConfig;
import com.github.tacplusdev.stratum.model.types.services.stratum.Stratum;
import com.github.tacplusdev.stratum.model.types.sys.accounting.Accounting.RpcOutcome;
import com.github.tacplusdev.stratum.model.types.sys.errors.ProtoException;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoKey;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoOp;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoReplayEntry;
import com.github.tacplusdev.stratum.model.types.vservices.accountingrecord.Accountingrecord.AccountingRecord;
import com.github.tacplusdev.stratum.model.types.vservices.query.Query;

/**
 * The accounting store (stratum#24) against real Hazelcast members and an
 * in-memory redo log with the redo service's rules, on a clock the test moves:
 * a record is hot in its map for the window, then in the sequencer's Lucene
 * index, then deleted through the redo at the end of its retention; queries
 * find it by subject, outcome, method, request and time wherever it is; a
 * member that becomes the sequencer rebuilds the index from the log.
 */
class AccountingTierTest {

    private static final String NS = "/tenants/acme0001";
    private static final long HOUR = 3_600_000L;
    private static final long WINDOW = HOUR;
    private static final long RETENTION = 24 * HOUR;
    private static final long T0 = 1_800_000_000_000L;

    private final List<HazelcastInstance> members = new ArrayList<>();
    private final List<RecordStore> stores = new ArrayList<>();
    private final List<AccountingTier> tiers = new ArrayList<>();
    private final String cluster = "stratum-accounting-test-" + UUID.randomUUID();
    private final AtomicLong now = new AtomicLong(T0);
    private final List<String> sequencerTraces = new CopyOnWriteArrayList<>();

    @AfterEach
    void down() {
        tiers.forEach(AccountingTier::shutdown);
        stores.forEach(RecordStore::shutdown);
        members.forEach(HazelcastInstance::shutdown);
    }

    private HazelcastInstance member() {
        Config cfg = StratumMapConfig.build("acme0001", MemberNetwork.alone(new InetSocketAddress("127.0.0.1", 5701)), 1, null);
        cfg.setClusterName(cluster);
        cfg.getNetworkConfig().getMemberAddressProviderConfig().setEnabled(false);
        cfg.getNetworkConfig().setPort(5901).setPortAutoIncrement(true);
        cfg.getNetworkConfig().getJoin().getTcpIpConfig().addMember("127.0.0.1");
        HazelcastInstance hz = Hazelcast.newHazelcastInstance(cfg);
        members.add(hz);
        return hz;
    }

    /** A member's store with its accounting tier, on the test's clock. */
    private AccountingTier tier(HazelcastInstance hz, RedoLog redo) {
        RecordStore s = new RecordStore(hz, new StratumRecordTypes(), redo, Duration.ofSeconds(5));
        stores.add(s);
        AccountingTier t = new AccountingTier(s, WINDOW, RETENTION, now::get, sequencerTraces::add);
        tiers.add(t);
        return t;
    }

    private RecordStore store(AccountingTier t) {
        return stores.get(tiers.indexOf(t));
    }

    /** A replayed store of one member over {@code redo}, its tier ready. */
    private AccountingTier started(RedoLog redo) throws ProtoException {
        AccountingTier t = tier(member(), redo);
        store(t).catchUp();
        assertTrue(t.ready());
        return t;
    }

    static AccountingRecord rec(String id, String subject, RpcOutcome outcome, long ts) {
        return AccountingRecord.newBuilder()
                .setAccountingId(id)
                .setSpiffeId("spiffe://cav" + NS + "/services/reporter")
                .setRequestId("req-" + id)
                .setSourceId("reporter-a1")
                .setTimestampMs(ts)
                .setMethod("reporter.Reporter/Report")
                .setCode(outcome == RpcOutcome.RPC_OUTCOME_PERMITTED ? 0 : 7)
                .setPrincipalSub(subject)
                .setNamespace(NS)
                .setOutcome(outcome)
                .setRecordsReturned(3)
                .build();
    }

    private static void insert(RecordStore s, AccountingRecord... rs) throws ProtoException {
        Query.RecordApplyRequest.Builder b = Query.RecordApplyRequest.newBuilder();
        for (AccountingRecord r : rs) {
            b.addOps(Query.RecordOp.newBuilder().setInsertIfAbsentAccountingRecord(
                    Query.InsertIfAbsentAccountingRecordRequest.newBuilder().setItem(r)));
        }
        s.apply(b.build());
    }

    private static Stratum.QueryAccountingRequest.Builder q() {
        return Stratum.QueryAccountingRequest.newBuilder().setTargetTenant("acme0001");
    }

    private static List<String> ids(Stratum.QueryAccountingResponse r) {
        List<String> out = new ArrayList<>();
        r.getRecordsList().forEach(x -> out.add(x.getAccountingId()));
        return out;
    }

    private static int hot(AccountingTier t) {
        return t.hot();
    }

    @Test
    void aRecordIsHotThenIndexedThenExpired() throws Exception {
        InMemoryRedoLog redo = new InMemoryRedoLog();
        AccountingTier t = started(redo);
        RecordStore s = store(t);
        insert(s, rec("a-1", "alice", RpcOutcome.RPC_OUTCOME_PERMITTED, T0));

        t.sweep();
        assertEquals(1, hot(t), "inside the window the record is hot");
        assertEquals(0, t.indexed());
        assertEquals(List.of("a-1"), ids(t.query(q().build())));

        now.set(T0 + WINDOW + 1);
        t.sweep();
        assertEquals(0, hot(t), "past the window it has left the map");
        assertEquals(1, t.indexed(), "and is in the index");
        assertEquals(List.of("a-1"), ids(t.query(q().build())));
        // Still the store's: a point read finds it, and its key is still taken.
        RecordStore.Stored got = s.get(AccountingTier.TYPE, RedoKey.newBuilder().setStringKey("a-1").build(), NS, "");
        assertEquals("alice", ((AccountingRecord) got.row).getPrincipalSub());
        ProtoException dup = assertThrows(ProtoException.class,
                () -> insert(s, rec("a-1", "mallory", RpcOutcome.RPC_OUTCOME_PERMITTED, T0)));
        assertEquals(ProtoException.ALREADY_EXISTS, dup.getCode());
        // Moving it wrote nothing: the log holds the one insert.
        assertEquals(1, redo.tail().size());

        now.set(T0 + RETENTION + 1);
        t.sweep();
        assertEquals(0, t.indexed(), "past its retention it is gone");
        assertEquals(List.of(), ids(t.query(q().build())));
        assertThrows(ProtoException.class,
                () -> s.get(AccountingTier.TYPE, RedoKey.newBuilder().setStringKey("a-1").build(), NS, ""));
        // Deleted through the redo, which compacts it away.
        RedoReplayEntry last = redo.tail().get(redo.tail().size() - 1);
        assertEquals(RedoOp.REDO_OP_DELETE, last.getChanges(0).getOp());
        assertEquals("a-1", last.getChanges(0).getKey().getStringKey());
    }

    @Test
    void queriesFindRecordsBySubjectOutcomeMethodRequestAndTimeHotOrIndexed() throws Exception {
        AccountingTier t = started(new InMemoryRedoLog());
        RecordStore s = store(t);
        insert(s, rec("o-1", "alice", RpcOutcome.RPC_OUTCOME_PERMITTED, T0),
                rec("o-2", "bob", RpcOutcome.RPC_OUTCOME_DENIED_AUTHZ, T0 + 1000),
                rec("o-3", "alice", RpcOutcome.RPC_OUTCOME_DENIED_AUTHZ, T0 + 2000));
        now.set(T0 + WINDOW + 1500);
        t.sweep(); // o-1 and o-2 move to the index; o-3 stays hot
        assertEquals(1, hot(t));
        assertEquals(2, t.indexed());
        insert(s, rec("n-1", "alice", RpcOutcome.RPC_OUTCOME_FAILED, T0 + WINDOW + 1400));

        assertEquals(List.of("n-1", "o-3", "o-2", "o-1"), ids(t.query(q().build())), "newest first, hot and indexed");
        assertEquals(List.of("n-1", "o-3", "o-1"), ids(t.query(q().setPrincipalSub("alice").build())));
        assertEquals(List.of("o-3", "o-2"),
                ids(t.query(q().setOutcome(RpcOutcome.RPC_OUTCOME_DENIED_AUTHZ).build())));
        assertEquals(List.of("o-3"), ids(t.query(q().setPrincipalSub("alice")
                .setOutcome(RpcOutcome.RPC_OUTCOME_DENIED_AUTHZ).build())));
        assertEquals(List.of("o-2"), ids(t.query(q().setRequestId("req-o-2").build())));
        assertEquals(List.of(), ids(t.query(q().setMethod("other.Other/Call").build())));
        assertEquals(List.of("o-3", "o-2"), ids(t.query(q().setFromMs(T0 + 1000).setToMs(T0 + 2001).build())),
                "from is inclusive, to exclusive");
        assertEquals(List.of("o-2", "o-1"), ids(t.query(q().setToMs(T0 + 2000).build())));
    }

    @Test
    void pagesWalkEveryRecordOnceNewestFirst() throws Exception {
        AccountingTier t = started(new InMemoryRedoLog());
        RecordStore s = store(t);
        List<String> want = new ArrayList<>();
        for (int i = 0; i < 7; i++) {
            // Two records share each timestamp: the id breaks the tie.
            insert(s, rec("p-" + i, "alice", RpcOutcome.RPC_OUTCOME_PERMITTED, T0 + (i / 2) * 1000L));
        }
        now.set(T0 + WINDOW + 1500); // p-0..p-3 indexed, p-4..p-6 hot
        t.sweep();
        assertEquals(4, t.indexed());
        for (int i = 6; i >= 0; i--) {
            want.add("p-" + i);
        }
        List<String> got = new ArrayList<>();
        String token = "";
        int pages = 0;
        do {
            Stratum.QueryAccountingResponse r = t.query(q().setPageSize(2).setPageToken(token).build());
            assertTrue(r.getRecordsCount() <= 2);
            got.addAll(ids(r));
            token = r.getNextPageToken();
            pages++;
        } while (!token.isEmpty());
        assertEquals(want, got);
        assertEquals(4, pages);
        assertEquals(ProtoException.INVALID_ARGUMENT,
                assertThrows(ProtoException.class, () -> t.query(q().setPageToken("not-a-token").build())).getCode());
        assertEquals(ProtoException.INVALID_ARGUMENT,
                assertThrows(ProtoException.class, () -> t.query(q().setPageSize(1001).build())).getCode());
    }

    @Test
    void aStartReplaysTheIndexFromTheLog() throws Exception {
        InMemoryRedoLog redo = new InMemoryRedoLog();
        AccountingTier first = started(redo);
        insert(store(first), rec("r-1", "alice", RpcOutcome.RPC_OUTCOME_PERMITTED, T0),
                rec("r-2", "bob", RpcOutcome.RPC_OUTCOME_FAILED, T0 + WINDOW));
        now.set(T0 + WINDOW + 1);
        first.sweep();
        assertEquals(1, first.indexed());

        // A whole restart: a new cluster replays the same log.
        tiers.remove(first);
        first.shutdown();
        RecordStore old = store(first);
        stores.remove(old);
        old.shutdown();
        members.remove(0).shutdown();

        AccountingTier again = started(redo);
        assertEquals(List.of("r-2", "r-1"), ids(again.query(q().build())));
        again.sweep();
        assertEquals(1, again.indexed(), "the record past the window is indexed again");
        assertEquals(List.of("r-1"), ids(again.query(q().setPrincipalSub("alice").build())));
    }

    @Test
    void aNewSequencerRebuildsTheIndexAndTheOldOneDropsIt() throws Exception {
        InMemoryRedoLog redo = new InMemoryRedoLog();
        AccountingTier first = started(redo);
        AccountingTier second = tier(member(), redo);
        assertFalse(store(second).isSequencer());
        insert(store(first), rec("h-1", "alice", RpcOutcome.RPC_OUTCOME_PERMITTED, T0),
                rec("h-2", "alice", RpcOutcome.RPC_OUTCOME_PERMITTED, T0 + WINDOW));
        now.set(T0 + WINDOW + 1);
        first.sweep();
        assertEquals(1, first.indexed());
        second.sweep();
        assertEquals(0, second.indexed(), "only the sequencer holds the index");

        // The sequencer leaves: the other member takes over, replays and rebuilds.
        RecordStore old = store(first);
        tiers.remove(first);
        first.shutdown();
        stores.remove(old);
        old.shutdown();
        members.remove(0).shutdown();
        RecordStore s = store(second);
        assertTrue(s.isSequencer());
        assertFalse(second.ready(), "a member that has not replayed as the sequencer does not answer");
        assertEquals(ProtoException.UNAVAILABLE,
                assertThrows(ProtoException.class, () -> second.query(q().build())).getCode());
        s.catchUp();
        assertTrue(second.ready());
        assertEquals(List.of("h-2", "h-1"), ids(second.query(q().build())));
        assertEquals(1, second.indexed(), "h-1 was indexed on the old sequencer; the new one has it from the log");
    }

    /** Standing rule (tacplus-dev/looper#51): a query forwarded to the sequencer carries its trace_id there. */
    @Test
    void aQueryOnAnotherMemberIsAnsweredByTheSequencerWithItsTraceId() throws Exception {
        InMemoryRedoLog redo = new InMemoryRedoLog();
        AccountingTier first = started(redo);
        AccountingTier second = tier(member(), redo);
        insert(store(first), rec("f-1", "alice", RpcOutcome.RPC_OUTCOME_PERMITTED, T0));
        now.set(T0 + WINDOW + 1);
        first.sweep();
        sequencerTraces.clear();

        Stratum.QueryAccountingResponse r = second.query(q().setTraceId("trace-fwd-1").build());
        assertEquals(List.of("f-1"), ids(r), "the indexed record is the sequencer's: the query was forwarded");
        assertEquals(List.of("trace-fwd-1"), sequencerTraces);
    }

    @Test
    void retentionIsNeverShorterThanTheWindow() throws Exception {
        AccountingTier t = started(new InMemoryRedoLog());
        t.setWindows(WINDOW, WINDOW / 2);
        insert(store(t), rec("w-1", "alice", RpcOutcome.RPC_OUTCOME_PERMITTED, T0));
        now.set(T0 + WINDOW / 2 + 1);
        t.sweep();
        assertEquals(Set.of("w-1"), new HashSet<>(ids(t.query(q().build()))),
                "past the retention asked for but inside the window: kept, since a retention below the window is the window");
        now.set(T0 + WINDOW + 1);
        t.sweep();
        assertEquals(0, hot(t));
        assertEquals(0, t.indexed(), "past the window, which is its retention too: gone");
    }
}
