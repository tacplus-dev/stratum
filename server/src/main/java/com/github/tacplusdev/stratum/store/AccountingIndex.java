// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.store;

import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.StoredFields;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.SearcherManager;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TermRangeQuery;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.util.BytesRef;

import com.google.protobuf.InvalidProtocolBufferException;

import com.github.tacplusdev.stratum.model.types.vservices.accountingrecord.Accountingrecord.AccountingRecord;

/**
 * The accounting records past their hot window, in a Lucene index held in
 * memory ({@link ByteBuffersDirectory}): nothing on disk, as everything in
 * Stratum (decisions: stratum-per-tenant-2026-10-25, item 5). The redo log is
 * the durability; the index is rebuilt from it by every replay on the
 * sequencer ({@link AccountingTier}).
 *
 * <p>Every criterion is an exact term or a time range, so nothing is analysed:
 * the identifiers are {@link StringField}s, the outcome its enum number, the
 * time a {@link LongPoint} with doc values to sort on. Each document stores
 * the row's bytes and its revision, so the index answers a point read too.
 *
 * <p>Its methods are synchronized: writes come from the sequencer's write path
 * and its sweep, reads from point reads and QueryAccounting, and a write is
 * visible to the next read.
 */
final class AccountingIndex implements AutoCloseable {

    static final String ID = "accounting_id";
    static final String SUBJECT = "principal_sub";
    static final String METHOD = "method";
    static final String OUTCOME = "outcome";
    static final String REQUEST = "request_id";
    static final String TIME = "timestamp_ms";
    private static final String ROW = "row";
    private static final String REVISION = "revision";

    /** Newest first: timestamp_ms, then accounting_id, both descending. */
    private static final Sort NEWEST_FIRST = new Sort(
            new SortField(TIME, SortField.Type.LONG, true),
            new SortField(ID, SortField.Type.STRING, true));

    /** One indexed record: its row and revision. */
    record Hit(AccountingRecord row, long revision) { }

    /** What a search matches; an empty or zero criterion matches every record. */
    record Criteria(String subject, String method, int outcome, String requestId, long fromMs, long toMs)
            implements Serializable {

        /** Whether {@code r} meets every criterion set: the same test the index's query makes. */
        boolean matches(AccountingRecord r) {
            return (subject.isEmpty() || subject.equals(r.getPrincipalSub()))
                    && (method.isEmpty() || method.equals(r.getMethod()))
                    && (outcome == 0 || outcome == r.getOutcomeValue())
                    && (requestId.isEmpty() || requestId.equals(r.getRequestId()))
                    && (fromMs == 0 || r.getTimestampMs() >= fromMs)
                    && (toMs == 0 || r.getTimestampMs() < toMs);
        }
    }

    /** A place in the newest-first order: the last record a page returned. */
    record After(long timestampMs, String accountingId) implements Serializable {

        /** Whether {@code r} comes after this place, newest first; ids compare as UTF-8 bytes, as the index's. */
        boolean precedes(AccountingRecord r) {
            return r.getTimestampMs() < timestampMs
                    || (r.getTimestampMs() == timestampMs && EntryId.compareUtf8(r.getAccountingId(), accountingId) < 0);
        }
    }

    private final ByteBuffersDirectory dir = new ByteBuffersDirectory();
    private final IndexWriter writer;
    private final SearcherManager searchers;
    private boolean dirty;
    private int size;

    AccountingIndex() {
        try {
            writer = new IndexWriter(dir, new IndexWriterConfig());
            searchers = new SearcherManager(writer, null);
        } catch (IOException e) {
            throw new UncheckedIOException("opening the in-memory accounting index", e);
        }
    }

    /** Adds the records, replacing any held under the same accounting_id. */
    synchronized void add(List<Hit> hits) {
        try {
            for (Hit h : hits) {
                writer.updateDocument(new Term(ID, h.row().getAccountingId()), document(h));
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        dirty = true;
        size = -1;
    }

    synchronized void remove(String accountingId) {
        try {
            writer.deleteDocuments(new Term(ID, accountingId));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        dirty = true;
        size = -1;
    }

    synchronized void clear() {
        try {
            writer.deleteAll();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        dirty = true;
        size = 0;
    }

    /** The record held under {@code accountingId}, or null. */
    synchronized Hit get(String accountingId) {
        List<Hit> hits = search(new TermQuery(new Term(ID, accountingId)), 1, null);
        return hits.isEmpty() ? null : hits.get(0);
    }

    /** How many records the index holds. */
    synchronized int size() {
        if (size < 0) {
            refresh();
            IndexSearcher s = acquire();
            try {
                size = s.getIndexReader().numDocs();
            } finally {
                release(s);
            }
        }
        return size;
    }

    /** Up to {@code limit} records that match, after {@code after} (null: from the newest), newest first. */
    synchronized List<Hit> search(Criteria c, After after, int limit) {
        BooleanQuery.Builder q = new BooleanQuery.Builder();
        q.add(new MatchAllDocsQuery(), BooleanClause.Occur.FILTER);
        term(q, SUBJECT, c.subject());
        term(q, METHOD, c.method());
        term(q, REQUEST, c.requestId());
        if (c.outcome() != 0) {
            term(q, OUTCOME, Integer.toString(c.outcome()));
        }
        if (c.fromMs() != 0 || c.toMs() != 0) {
            long from = c.fromMs() == 0 ? Long.MIN_VALUE : c.fromMs();
            long to = c.toMs() == 0 ? Long.MAX_VALUE : c.toMs() - 1;
            q.add(LongPoint.newRangeQuery(TIME, from, to), BooleanClause.Occur.FILTER);
        }
        if (after != null) {
            BooleanQuery.Builder sameTime = new BooleanQuery.Builder()
                    .add(LongPoint.newExactQuery(TIME, after.timestampMs()), BooleanClause.Occur.FILTER)
                    .add(TermRangeQuery.newStringRange(ID, null, after.accountingId(), true, false),
                            BooleanClause.Occur.FILTER);
            BooleanQuery.Builder past = new BooleanQuery.Builder()
                    .add(after.timestampMs() == Long.MIN_VALUE
                            ? new BooleanQuery.Builder().build()
                            : LongPoint.newRangeQuery(TIME, Long.MIN_VALUE, after.timestampMs() - 1),
                            BooleanClause.Occur.SHOULD)
                    .add(sameTime.build(), BooleanClause.Occur.SHOULD)
                    .setMinimumNumberShouldMatch(1);
            q.add(past.build(), BooleanClause.Occur.FILTER);
        }
        return search(q.build(), limit, NEWEST_FIRST);
    }

    /** Up to {@code limit} records whose timestamp_ms is before {@code cutoffMs}, oldest first. */
    synchronized List<Hit> olderThan(long cutoffMs, int limit) {
        if (cutoffMs == Long.MIN_VALUE) {
            return List.of();
        }
        return search(LongPoint.newRangeQuery(TIME, Long.MIN_VALUE, cutoffMs - 1), limit,
                new Sort(new SortField(TIME, SortField.Type.LONG, false)));
    }

    private static void term(BooleanQuery.Builder q, String field, String value) {
        if (!value.isEmpty()) {
            q.add(new TermQuery(new Term(field, value)), BooleanClause.Occur.FILTER);
        }
    }

    private List<Hit> search(Query q, int limit, Sort sort) {
        refresh();
        IndexSearcher s = acquire();
        try {
            if (limit < 1) {
                return List.of();
            }
            ScoreDoc[] docs = sort == null ? s.search(q, limit).scoreDocs : s.search(q, limit, sort).scoreDocs;
            StoredFields stored = s.storedFields();
            List<Hit> out = new ArrayList<>(docs.length);
            for (ScoreDoc d : docs) {
                Document doc = stored.document(d.doc);
                BytesRef row = doc.getBinaryValue(ROW);
                out.add(new Hit(AccountingRecord.parseFrom(
                        java.util.Arrays.copyOfRange(row.bytes, row.offset, row.offset + row.length)),
                        doc.getField(REVISION).numericValue().longValue()));
            }
            return out;
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException("the accounting index holds a row that does not parse", e);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            release(s);
        }
    }

    private static Document document(Hit h) {
        AccountingRecord r = h.row();
        Document d = new Document();
        d.add(new StringField(ID, r.getAccountingId(), Field.Store.NO));
        d.add(new SortedDocValuesField(ID, new BytesRef(r.getAccountingId())));
        d.add(new StringField(SUBJECT, r.getPrincipalSub(), Field.Store.NO));
        d.add(new StringField(METHOD, r.getMethod(), Field.Store.NO));
        d.add(new StringField(REQUEST, r.getRequestId(), Field.Store.NO));
        d.add(new StringField(OUTCOME, Integer.toString(r.getOutcomeValue()), Field.Store.NO));
        d.add(new LongPoint(TIME, r.getTimestampMs()));
        d.add(new NumericDocValuesField(TIME, r.getTimestampMs()));
        d.add(new StoredField(ROW, r.toByteArray()));
        d.add(new StoredField(REVISION, h.revision()));
        return d;
    }

    private void refresh() {
        if (!dirty) {
            return;
        }
        try {
            searchers.maybeRefreshBlocking();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        dirty = false;
    }

    private IndexSearcher acquire() {
        try {
            return searchers.acquire();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void release(IndexSearcher s) {
        try {
            searchers.release(s);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public synchronized void close() {
        try {
            searchers.close();
            writer.close();
            dir.close();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
