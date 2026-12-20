// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.store;

import java.io.Serializable;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;

import com.github.tacplusdev.stratum.model.types.sys.errors.ProtoException;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoKey;
import com.github.tacplusdev.stratum.model.types.sys.spec.Spec.Durability;

/**
 * One conditional write from a record-plane operation or a client writer:
 * what it does to which entry, and on what condition.
 */
public final class WriteOp {

    public enum Kind { PUT, INSERT_IF_ABSENT, REPLACE_IF_PRESENT, REPLACE_IF_UNCHANGED, DELETE }

    final Kind kind;
    final RecordType type;
    final EntryId entry;
    /** The new row for every kind but DELETE. */
    final Message item;
    /** The namespace the op is held to: the row's, or a delete's request field. */
    final String namespace;
    /**
     * REPLACE_IF_UNCHANGED's expected revision, null when it expects a value; a DELETE's when it
     * is conditional ({@link #deleteIfRevision}, or a purge), null otherwise.
     */
    final Long expectedRevision;
    /** REPLACE_IF_UNCHANGED's expected stored row; null when it expects a revision. */
    final Message expectedItem;
    /** What the write asked for; never lower than its type's level by the time it runs. */
    final Durability durability;
    /**
     * A purge ({@link #purge}): a DELETE of a soft deletion past its grace, at {@link #expectedRevision}.
     * Only the sequencer's own sweep builds one; no client op decodes to it and it is never forwarded.
     */
    final boolean purge;

    private WriteOp(Kind kind, RecordType type, RedoKey key, Message item, String namespace,
                    Long expectedRevision, Message expectedItem, Durability durability) {
        this(kind, type, key, item, namespace, expectedRevision, expectedItem, durability, false);
    }

    private WriteOp(Kind kind, RecordType type, RedoKey key, Message item, String namespace,
                    Long expectedRevision, Message expectedItem, Durability durability, boolean purge) {
        this.kind = kind;
        this.type = type;
        this.entry = new EntryId(type.fullName(), key);
        this.item = item;
        this.namespace = namespace == null ? "" : namespace;
        this.expectedRevision = expectedRevision;
        this.expectedItem = expectedItem;
        this.durability = durability;
        this.purge = purge;
    }

    public static WriteOp put(RecordType type, Message item, Durability durability) {
        return new WriteOp(Kind.PUT, type, type.keyOf(item), item, type.namespaceOf(item), null, null, durability);
    }

    public static WriteOp insertIfAbsent(RecordType type, Message item, Durability durability) {
        return new WriteOp(Kind.INSERT_IF_ABSENT, type, type.keyOf(item), item, type.namespaceOf(item),
                null, null, durability);
    }

    public static WriteOp replaceIfPresent(RecordType type, Message item, Durability durability) {
        return new WriteOp(Kind.REPLACE_IF_PRESENT, type, type.keyOf(item), item, type.namespaceOf(item),
                null, null, durability);
    }

    public static WriteOp replaceIfRevision(RecordType type, Message item, long expectedRevision,
                                            Durability durability) {
        return new WriteOp(Kind.REPLACE_IF_UNCHANGED, type, type.keyOf(item), item, type.namespaceOf(item),
                expectedRevision, null, durability);
    }

    public static WriteOp replaceIfItem(RecordType type, Message item, Message expectedItem,
                                        Durability durability) {
        return new WriteOp(Kind.REPLACE_IF_UNCHANGED, type, type.keyOf(item), item, type.namespaceOf(item),
                null, expectedItem, durability);
    }

    public static WriteOp delete(RecordType type, RedoKey key, String namespace, Durability durability) {
        return new WriteOp(Kind.DELETE, type, key, null, namespace, null, null, durability);
    }

    /** A DELETE applied only if the entry is still at {@code expectedRevision}; ABORTED otherwise. */
    public static WriteOp deleteIfRevision(RecordType type, RedoKey key, String namespace, long expectedRevision,
                                           Durability durability) {
        return new WriteOp(Kind.DELETE, type, key, null, namespace, expectedRevision, null, durability);
    }

    /**
     * The purge of {@code type}'s entry {@code key} (stratum#89): applied only if the entry is still the soft
     * deletion at {@code expectedRevision} and past its deadline at the write's own time (D5); refused ABORTED
     * otherwise. Held to no namespace.
     */
    static WriteOp purge(RecordType type, RedoKey key, long expectedRevision) {
        return new WriteOp(Kind.DELETE, type, key, null, "", expectedRevision, null, type.durability(), true);
    }

    /** A forwarded single write names the record by its proto name and carries its key and rows as bytes. */
    record Forwarded(Kind kind, String typeName, ByteString key, ByteString item, String namespace,
                     Long expectedRevision, ByteString expectedItem, int durability) implements Serializable {
        WriteOp decode(RecordTypes types) throws InvalidProtocolBufferException {
            RecordType type = types.byName(typeName);
            if (type == null) {
                throw new ProtoException(ProtoException.INVALID_ARGUMENT, "unknown record type " + typeName);
            }
            Message row = item == null ? null : type.parse(item);
            Message expected = expectedItem == null ? null : type.parse(expectedItem);
            return new WriteOp(kind, type, RedoKey.parseFrom(key), row, namespace,
                    expectedRevision, expected, Durability.forNumber(durability));
        }
    }

    Forwarded forSequencer() {
        if (purge) {
            // Forwarded, it would arrive as a plain DELETE, which no longer checks the revision or the deadline.
            throw new IllegalStateException("a purge runs on the sequencer that decided it; it is never forwarded");
        }
        return new Forwarded(kind, type.fullName(), entry.key().toByteString(),
                item == null ? null : item.toByteString(), namespace, expectedRevision,
                expectedItem == null ? null : expectedItem.toByteString(), durability.getNumber());
    }

    public Kind kind() { return kind; }

    public EntryId entry() { return entry; }

    @Override
    public String toString() {
        return kind + " " + entry;
    }
}
