// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.store;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.hazelcast.cluster.Member;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.HazelcastInstanceAware;
import com.hazelcast.map.IMap;
import com.hazelcast.query.Predicate;

import com.github.tacplusdev.stratum.model.types.services.stratum.Stratum;
import com.github.tacplusdev.stratum.model.types.sys.errors.ProtoException;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoChange;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoOp;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoReplayEntry;
import com.github.tacplusdev.stratum.model.types.vservices.accountingrecord.Accountingrecord.AccountingRecord;

/**
 * A tenant's accounting records (stratum#24): hot in their Hazelcast map for
 * the hot window, then in an in-memory Lucene index, searchable by subject,
 * method, outcome, request and time, until their retention ends and the store
 * deletes them through the redo.
 *
 * <h2>Where a record is</h2>
 * <ul>
 *   <li><b>Hot:</b> written like any record (InsertIfAbsent or Apply, acked by
 *       the redo at LOCAL), it is in the map {@value #TYPE}, replicated across
 *       the members.</li>
 *   <li><b>Indexed:</b> once its timestamp_ms is older than the hot window, the
 *       sweep moves it into the {@link AccountingIndex} on the sequencer
 *       ({@link RecordStore#moveToTier}). Nothing is written: the row is
 *       unchanged and still in the log. The store still finds it there for a
 *       write's condition and a point read.</li>
 *   <li><b>Gone:</b> once it is older than its retention, the sweep deletes it
 *       through the redo ({@link RecordStore#expire}), which compacts it away.</li>
 * </ul>
 *
 * <h2>Only on the sequencer</h2>
 * The index is the sequencer's alone, as the write path is: QueryAccounting on
 * any other member is forwarded there. Every replay rebuilds it from the whole
 * log, so a member that becomes the sequencer holds every indexed record
 * before it serves a query; a member that stops being it drops its index.
 * Nothing of it is durable: a restart replays it back.
 */
public final class AccountingTier implements Tier {

    private static final Logger log = LoggerFactory.getLogger(AccountingTier.class);

    /** The accounting record's full proto name, its map's name. */
    public static final String TYPE = "accountingrecord.AccountingRecord";

    /** Rows moved or expired per step of a sweep: one redo append per expiry step. */
    static final int BATCH = 500;
    static final int DEFAULT_PAGE = 100;
    static final int MAX_PAGE = 1000;

    private static final String USER_CONTEXT_KEY = "stratum.accounting-tier";

    private final RecordStore store;
    private final RecordType type;
    private final LongSupplier clock;
    private final Consumer<String> onSequencerWork;
    private final AccountingIndex index = new AccountingIndex();
    private volatile long hotWindowMs;
    private volatile long retentionMs;
    /** The index holds every record past the window: set by a replay on this member, cleared when it stops being the sequencer. */
    private volatile boolean ready;

    public AccountingTier(RecordStore store, long hotWindowMs, long retentionMs) {
        this(store, hotWindowMs, retentionMs, System::currentTimeMillis, traceId -> { });
    }

    /** {@code onSequencerWork} is handed the trace_id of each query this member answers as the sequencer. */
    AccountingTier(RecordStore store, long hotWindowMs, long retentionMs, LongSupplier clock,
                   Consumer<String> onSequencerWork) {
        this.store = store;
        this.type = store.types().byName(TYPE);
        if (type == null) {
            throw new IllegalStateException("the store holds no " + TYPE);
        }
        this.clock = clock;
        this.onSequencerWork = onSequencerWork;
        setWindows(hotWindowMs, retentionMs);
        store.hazelcast().getUserContext().put(USER_CONTEXT_KEY, this);
        store.setTier(this);
    }

    /**
     * Sets the hot window and the retention; a retention shorter than the window
     * is the window, so a record is indexed before it is dropped.
     */
    public void setWindows(long hotWindowMs, long retentionMs) {
        this.hotWindowMs = hotWindowMs;
        this.retentionMs = Math.max(retentionMs, hotWindowMs);
    }

    // -----------------------------------------------------------------------
    // Tier
    // -----------------------------------------------------------------------

    @Override
    public RecordStore.Stored row(RecordType t, String mapKey) {
        if (!TYPE.equals(t.fullName())) {
            return null;
        }
        AccountingIndex.Hit h = index.get(mapKey);
        return h == null ? null : new RecordStore.Stored(h.row(), h.revision());
    }

    @Override
    public void moved(RecordType t, List<Moved> rows) {
        List<AccountingIndex.Hit> hits = new ArrayList<>(rows.size());
        for (Moved m : rows) {
            hits.add(new AccountingIndex.Hit((AccountingRecord) m.stored().row, m.stored().revision));
        }
        index.add(hits);
    }

    @Override
    public void deleted(RecordType t, String mapKey) {
        if (t.fullName().equals(TYPE)) {
            index.remove(mapKey);
        }
    }

    /** Every replay rebuilds the index from the whole log. */
    @Override
    public Tier.Replay replay() {
        ready = false;
        return new Rebuild();
    }

    /** The live accounting rows of one replay: what is not hot is the index's. */
    private final class Rebuild implements Tier.Replay {
        private final Map<String, AccountingIndex.Hit> live = new HashMap<>();

        @Override
        public void entry(RedoReplayEntry e) {
            for (RedoChange c : e.getChangesList()) {
                if (!c.getRecordType().equals(TYPE)) {
                    continue;
                }
                String key = EntryId.mapKey(c.getKey());
                if (c.getOp() == RedoOp.REDO_OP_DELETE) {
                    live.remove(key);
                    continue;
                }
                try {
                    live.put(key, new AccountingIndex.Hit(AccountingRecord.parseFrom(c.getValue()), c.getRevision()));
                } catch (InvalidProtocolBufferException ex) {
                    throw new IllegalStateException("redo entry seq " + e.getSeq() + " holds a " + TYPE
                            + " that does not parse", ex);
                }
            }
        }

        @Override
        public void end() {
            Set<String> hot = new HashSet<>(store.hazelcast().<String, Message>getMap(TYPE).keySet());
            List<AccountingIndex.Hit> indexed = new ArrayList<>();
            for (Map.Entry<String, AccountingIndex.Hit> e : live.entrySet()) {
                if (!hot.contains(e.getKey())) {
                    indexed.add(e.getValue());
                }
            }
            index.clear();
            index.add(indexed);
            ready = true;
            log.info("accounting: {} record(s) indexed, {} hot", indexed.size(), live.size() - indexed.size());
        }
    }

    /** Whether the index holds every record past the window: on the sequencer, once it has replayed. */
    public boolean ready() {
        return ready;
    }

    /** Test seam: how many records the index holds. */
    int indexed() {
        return index.size();
    }

    /** Test seam: how many records are hot. */
    int hot() {
        return store.hazelcast().getMap(TYPE).size();
    }

    // -----------------------------------------------------------------------
    // The sweep
    // -----------------------------------------------------------------------

    /**
     * One sweep: on the sequencer, moves every hot record past the window into
     * the index and deletes every record past its retention; on any other
     * member, drops the index it no longer serves. Background work: no request
     * causes it.
     */
    public void sweep() {
        if (!store.isSequencer()) {
            if (ready || index.size() > 0) {
                ready = false;
                index.clear();
                log.info("accounting: this member is no longer the sequencer; its index is dropped");
            }
            return;
        }
        if (!ready || !store.inSync()) {
            return; // the keeper's replay rebuilds it
        }
        long now = clock.getAsLong();
        int moved = store.moveToTier(type, new Before(now - hotWindowMs), BATCH);
        int expired = 0;
        while (true) {
            List<AccountingIndex.Hit> old = index.olderThan(now - retentionMs, BATCH);
            if (old.isEmpty()) {
                break;
            }
            List<WriteOp> deletes = new ArrayList<>(old.size());
            for (AccountingIndex.Hit h : old) {
                deletes.add(WriteOp.delete(type, type.keyOf(h.row()), "", type.durability()));
            }
            try {
                // trace: unrelated: retention is the store's own lifecycle, no request causes it
                store.expire(deletes);
            } catch (ProtoException e) {
                log.warn("accounting: expiring {} record(s) failed, retrying at the next sweep: {}",
                        deletes.size(), e.getMessage());
                break;
            }
            expired += old.size();
            if (old.size() < BATCH) {
                break;
            }
        }
        if (moved > 0 || expired > 0) {
            log.info("accounting: {} record(s) moved to the index, {} expired", moved, expired);
        }
    }

    /** Selects the hot rows whose timestamp_ms is before a cutoff; runs on the members that own them. */
    static final class Before implements Predicate<String, Message>, Serializable {
        private static final long serialVersionUID = 1L;
        private final long cutoffMs;

        Before(long cutoffMs) {
            this.cutoffMs = cutoffMs;
        }

        @Override
        public boolean apply(Map.Entry<String, Message> e) {
            return e.getValue() instanceof AccountingRecord r && r.getTimestampMs() < cutoffMs;
        }
    }

    /** Selects the hot rows a query's criteria match; runs on the members that own them. */
    static final class Matching implements Predicate<String, Message>, Serializable {
        private static final long serialVersionUID = 1L;
        private final AccountingIndex.Criteria criteria;
        private final AccountingIndex.After after;

        Matching(AccountingIndex.Criteria criteria, AccountingIndex.After after) {
            this.criteria = criteria;
            this.after = after;
        }

        @Override
        public boolean apply(Map.Entry<String, Message> e) {
            return e.getValue() instanceof AccountingRecord r && criteria.matches(r)
                    && (after == null || after.precedes(r));
        }
    }

    // -----------------------------------------------------------------------
    // QueryAccounting
    // -----------------------------------------------------------------------

    /**
     * The records that match the request, newest first, a page at a time: the
     * hot ones and the indexed ones alike. Answered on the sequencer; any other
     * member forwards the request, its trace_id with it.
     */
    public Stratum.QueryAccountingResponse query(Stratum.QueryAccountingRequest request) throws ProtoException {
        store.requireReadable();
        if (!store.isSequencer()) {
            return forward(request);
        }
        return queryHere(request);
    }

    Stratum.QueryAccountingResponse queryHere(Stratum.QueryAccountingRequest request) throws ProtoException {
        onSequencerWork.accept(request.getTraceId());
        if (!ready) {
            throw new ProtoException(ProtoException.UNAVAILABLE,
                    "the accounting index is being rebuilt from the redo service; retry");
        }
        int limit = request.getPageSize() == 0 ? DEFAULT_PAGE : request.getPageSize();
        if (limit < 0 || limit > MAX_PAGE) {
            throw new ProtoException(ProtoException.INVALID_ARGUMENT,
                    "page_size " + request.getPageSize() + " is not between 0 and " + MAX_PAGE);
        }
        if (request.getFromMs() < 0 || request.getToMs() < 0) {
            throw new ProtoException(ProtoException.INVALID_ARGUMENT, "from_ms and to_ms are never negative");
        }
        AccountingIndex.Criteria criteria = new AccountingIndex.Criteria(request.getPrincipalSub(),
                request.getMethod(), request.getOutcomeValue(), request.getRequestId(),
                request.getFromMs(), request.getToMs());
        AccountingIndex.After after = decodeToken(request.getPageToken());

        // Newest first, one record per accounting_id: a record the sweep moves
        // while this reads is in the index before it leaves the map, so reading
        // the map first sees it in one or the other, at worst both.
        // The first limit + 1 of each, merged, hold the first limit + 1 of all:
        // the page, and whether there is another.
        TreeMap<AccountingIndex.After, AccountingRecord> page = new TreeMap<>(NEWEST_FIRST);
        IMap<String, Message> hot = store.hazelcast().getMap(TYPE);
        for (Message m : hot.values(new Matching(criteria, after))) {
            keep(page, (AccountingRecord) m, limit + 1);
        }
        for (AccountingIndex.Hit h : index.search(criteria, after, limit + 1)) {
            keep(page, h.row(), limit + 1);
        }
        Stratum.QueryAccountingResponse.Builder out = Stratum.QueryAccountingResponse.newBuilder();
        AccountingIndex.After last = null;
        for (Map.Entry<AccountingIndex.After, AccountingRecord> e : page.entrySet()) {
            if (out.getRecordsCount() == limit) {
                out.setNextPageToken(encodeToken(last));
                break;
            }
            out.addRecords(e.getValue());
            last = e.getKey();
        }
        return out.build();
    }

    /** Adds {@code r} to the page, keeping at most {@code max}, the newest. */
    private static void keep(TreeMap<AccountingIndex.After, AccountingRecord> page, AccountingRecord r, int max) {
        page.put(new AccountingIndex.After(r.getTimestampMs(), r.getAccountingId()), r);
        if (page.size() > max) {
            page.pollLastEntry();
        }
    }

    /** Newest first: timestamp_ms descending, then accounting_id descending as UTF-8 bytes. */
    private static final Comparator<AccountingIndex.After> NEWEST_FIRST = (a, b) -> {
        int c = Long.compare(b.timestampMs(), a.timestampMs());
        return c != 0 ? c : EntryId.compareUtf8(b.accountingId(), a.accountingId());
    };

    /** The page token: where the last page ended, opaque to the caller. */
    static String encodeToken(AccountingIndex.After a) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(
                (a.timestampMs() + ":" + a.accountingId()).getBytes(StandardCharsets.UTF_8));
    }

    static AccountingIndex.After decodeToken(String token) throws ProtoException {
        if (token.isEmpty()) {
            return null;
        }
        try {
            String s = new String(Base64.getUrlDecoder().decode(token), StandardCharsets.UTF_8);
            int colon = s.indexOf(':');
            return new AccountingIndex.After(Long.parseLong(s.substring(0, colon)), s.substring(colon + 1));
        } catch (IllegalArgumentException | IndexOutOfBoundsException e) {
            throw new ProtoException(ProtoException.INVALID_ARGUMENT, "page_token is not one this store issued");
        }
    }

    private Stratum.QueryAccountingResponse forward(Stratum.QueryAccountingRequest request) throws ProtoException {
        HazelcastInstance hz = store.hazelcast();
        Member sequencer = hz.getCluster().getMembers().iterator().next();
        RecordStore.SequencerCall.Reply reply;
        try {
            Future<RecordStore.SequencerCall.Reply> f = hz.getExecutorService(RecordStore.SEQUENCER_EXECUTOR)
                    .submitToMember(new QueryCall(request.toByteArray()), sequencer);
            reply = f.get(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ProtoException(ProtoException.CANCELLED, "interrupted forwarding to the sequencer", e);
        } catch (ExecutionException | TimeoutException | RuntimeException e) {
            throw new ProtoException(ProtoException.UNAVAILABLE,
                    "the store's sequencer " + sequencer.getAddress() + " did not answer: " + e.getMessage(), e);
        }
        try {
            return Stratum.QueryAccountingResponse.parseFrom(reply.unwrap());
        } catch (InvalidProtocolBufferException e) {
            throw new ProtoException(ProtoException.INTERNAL, "sequencer reply: " + e.getMessage(), e);
        }
    }

    /** A QueryAccounting sent to the sequencer member: the request, trace_id included. */
    static final class QueryCall implements Callable<RecordStore.SequencerCall.Reply>, Serializable,
            HazelcastInstanceAware {
        private static final long serialVersionUID = 1L;
        private final byte[] request;
        private transient HazelcastInstance hz;

        QueryCall(byte[] request) {
            this.request = request;
        }

        @Override
        public void setHazelcastInstance(HazelcastInstance hz) {
            this.hz = hz;
        }

        @Override
        public RecordStore.SequencerCall.Reply call() {
            AccountingTier tier = (AccountingTier) hz.getUserContext().get(USER_CONTEXT_KEY);
            try {
                if (tier == null || !tier.store.isSequencer()) {
                    throw new ProtoException(ProtoException.UNAVAILABLE,
                            "this member is no longer the store's sequencer; retry");
                }
                return new RecordStore.SequencerCall.Reply(
                        tier.queryHere(Stratum.QueryAccountingRequest.parseFrom(request)).toByteArray(), 0, null);
            } catch (ProtoException e) {
                return new RecordStore.SequencerCall.Reply(null, e.getCode(), e.getMessage());
            } catch (InvalidProtocolBufferException e) {
                return new RecordStore.SequencerCall.Reply(null, ProtoException.INVALID_ARGUMENT, e.getMessage());
            }
        }
    }

    public void shutdown() {
        try {
            store.hazelcast().getUserContext().remove(USER_CONTEXT_KEY, this);
        } catch (RuntimeException ignored) {
            // The member is already down.
        }
        index.close();
    }
}
