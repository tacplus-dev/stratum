// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.store;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.SearcherManager;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.IOUtils;

import com.google.protobuf.ByteString;

import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoChange;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoOp;
import com.github.tacplusdev.stratum.model.types.sys.spec.Spec.Durability;

/**
 * Derived latest values for the local journal only. Every recovery starts from
 * an empty index, even if a previous writer committed Lucene files. No Lucene
 * commit is a substitute for a forced Apply in the journal.
 */
final class LocalRecordIndex implements AutoCloseable {
    private final Path root;
    private final RecordTypes types;
    private final Map<String, Rows> indexes = new HashMap<>();

    LocalRecordIndex(Path root, RecordTypes types) {
        this.root = root;
        this.types = types;
    }

    // Types come from the generated registry, never from an arbitrary path in the log.
    synchronized void stage(List<RedoChange> changes) {
        try {
            for (RedoChange change : changes) {
                RecordType type = types.byName(change.getRecordType());
                if (type == null || type.durability() == Durability.DURABILITY_MEMORY) {
                    continue;
                }
                Rows rows = indexes.get(type.fullName());
                if (rows == null) {
                    rows = new Rows(root.resolve(type.fullName()));
                    indexes.put(type.fullName(), rows);
                }
                String key = EntryId.mapKey(change.getKey());
                Term id = new Term("_key", key);
                if (change.getOp() == RedoOp.REDO_OP_DELETE) {
                    rows.writer.deleteDocuments(id);
                } else {
                    Document doc = new Document();
                    doc.add(new StringField("_key", key, Field.Store.YES));
                    doc.add(new StoredField("_revision", change.getRevision()));
                    doc.add(new StoredField("_proto", change.getValue().toByteArray()));
                    rows.writer.updateDocument(id, doc);
                }
                rows.dirty = true;
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    // Once per whole Apply or complete replay. Entry locks cover the matching
    // cache updates; the replay gate excludes point reads during a rebuild.
    synchronized void publish() {
        try {
            for (Rows rows : indexes.values()) {
                if (rows.dirty) {
                    rows.writer.commit();
                    rows.searchers.maybeRefreshBlocking();
                    rows.dirty = false;
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    synchronized long size(RecordType type) {
        Rows rows = indexes.get(type.fullName());
        return rows == null ? 0 : rows.writer.getDocStats().numDocs;
    }

    synchronized RecordStore.Stored get(RecordType type, String key) {
        Rows rows = indexes.get(type.fullName());
        if (rows == null) {
            return null;
        }
        try {
            var reader = rows.searchers.acquire();
            try {
                var found = reader.search(new TermQuery(new Term("_key", key)), 1);
                if (found.scoreDocs.length == 0) {
                    return null;
                }
                Document doc = reader.storedFields().document(found.scoreDocs[0].doc);
                BytesRef data = doc.getBinaryValue("_proto");
                return new RecordStore.Stored(type.parse(ByteString.copyFrom(data.bytes, data.offset, data.length)),
                        doc.getField("_revision").numericValue().longValue());
            } finally {
                rows.searchers.release(reader);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public synchronized void close() {
        try {
            IOUtils.close(indexes.values());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            indexes.clear();
        }
    }

    private static final class Rows implements java.io.Closeable {
        final FSDirectory directory;
        final IndexWriter writer;
        final SearcherManager searchers;
        boolean dirty;

        Rows(Path path) throws IOException {
            directory = FSDirectory.open(path);
            try {
                writer = new IndexWriter(directory, new IndexWriterConfig()
                        .setOpenMode(IndexWriterConfig.OpenMode.CREATE).setCommitOnClose(false));
                try {
                    searchers = new SearcherManager(writer, true, true, null);
                } catch (IOException | RuntimeException e) {
                    writer.close();
                    throw e;
                }
            } catch (IOException | RuntimeException e) {
                directory.close();
                throw e;
            }
        }

        @Override
        public void close() throws IOException {
            IOUtils.close(searchers, writer, directory);
        }
    }
}
