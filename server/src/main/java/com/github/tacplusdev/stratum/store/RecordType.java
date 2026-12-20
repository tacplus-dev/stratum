// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.store;

import java.time.Duration;
import java.util.function.Function;
import java.util.function.Predicate;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.Parser;

import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoKey;
import com.github.tacplusdev.stratum.model.types.sys.spec.Spec.Durability;

/**
 * What the store needs to know about one record type, built per type by the
 * generated {@code StratumRecordTypes} from its {@code (spec.record)}: its name,
 * the durability its writes are acked at, and how to read a row's key and
 * owning namespace.
 */
public final class RecordType {

    private final String fullName;
    private final Durability durability;
    private final Parser<? extends Message> parser;
    private final Function<Message, RedoKey> keyOf;
    private final Function<Message, String> namespaceOf;
    private final Predicate<Message> deleted;
    private final Long deletionGraceMs;

    public RecordType(String fullName, Durability durability, Parser<? extends Message> parser,
                      Function<Message, RedoKey> keyOf, Function<Message, String> namespaceOf) {
        this(fullName, durability, parser, keyOf, namespaceOf, row -> false);
    }

    public RecordType(String fullName, Durability durability, Parser<? extends Message> parser,
                      Function<Message, RedoKey> keyOf, Function<Message, String> namespaceOf,
                      Predicate<Message> deleted) {
        this(fullName, durability, parser, keyOf, namespaceOf, deleted, null);
    }

    /**
     * A type whose soft deletions expire {@code deletionGrace} after their stamp (null: never). Get, List,
     * every write and the store's change feed honour it, the generated watch asks the feed again right
     * before each delivery ({@link ChangeFeed#deliverable}), and the sequencer purges a row past it
     * ({@link RecordStore#purgeExpired}). The generated types pass each flagged type's
     * {@code residency.deleted_max_age_seconds} (stratum#89).
     */
    public RecordType(String fullName, Durability durability, Parser<? extends Message> parser,
               Function<Message, RedoKey> keyOf, Function<Message, String> namespaceOf,
               Predicate<Message> deleted, Duration deletionGrace) {
        this.deletionGraceMs = deletionGrace == null ? null : deletionGrace.toMillis();
        if (deletionGraceMs != null && deletionGraceMs <= 0) {
            throw new IllegalArgumentException("deletion grace must be positive");
        }
        if (deletionGraceMs != null && durability == Durability.DURABILITY_MEMORY) {
            throw new IllegalArgumentException("deletion grace requires durable rows");
        }
        this.deleted = deleted;
        this.fullName = fullName;
        this.durability = durability == Durability.DURABILITY_UNSPECIFIED ? Durability.DURABILITY_LOCAL : durability;
        this.parser = parser;
        this.keyOf = keyOf;
        this.namespaceOf = namespaceOf;
    }

    /** The record's full proto name; also the name of its Hazelcast map. */
    public String fullName() { return fullName; }

    /** The level a write of this type is acked at unless it asks for more. */
    public Durability durability() { return durability; }

    public RedoKey keyOf(Message row) { return keyOf.apply(row); }

    public String namespaceOf(Message row) { return namespaceOf.apply(row); }

    boolean isDeleted(Message row) { return deleted.test(row); }

    boolean hasDeletionGrace() { return deletionGraceMs != null; }

    /**
     * When {@code row}'s soft deletion, stamped {@code deletedAtMs}, expires: 0 when
     * it never does (no grace, not flagged, or an unknown, unstamped deletion). A deadline past
     * {@code Long.MAX_VALUE} is {@code Long.MAX_VALUE}, which no real store time reaches.
     */
    long deletionDeadline(Message row, long deletedAtMs) {
        if (deletionGraceMs == null || deletedAtMs <= 0 || !isDeleted(row)) {
            return 0;
        }
        return stampDeadline(deletedAtMs);
    }

    /**
     * {@link #deletionDeadline} of a row known to be flagged, from its stamp alone: 0 when it never expires (no
     * grace, or no stamp).
     */
    long stampDeadline(long deletedAtMs) {
        if (deletionGraceMs == null || deletedAtMs <= 0) {
            return 0;
        }
        return deletedAtMs > Long.MAX_VALUE - deletionGraceMs ? Long.MAX_VALUE : deletedAtMs + deletionGraceMs;
    }

    public Message parse(ByteString bytes) throws InvalidProtocolBufferException {
        return parser.parseFrom(bytes);
    }

    @Override
    public String toString() {
        return fullName + " (" + durability + ")";
    }
}
