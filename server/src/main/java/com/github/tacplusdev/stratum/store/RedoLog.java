// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.store;

import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

import com.github.tacplusdev.stratum.model.types.sys.errors.ProtoException;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoAppend;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoReplayEntry;

/**
 * The store's view of the tenant's journal, its log, which is the database.
 * Entries are the sys redolog messages, used only as the log's format: no redo
 * service is involved. {@link ReplicatedJournal}, on every member's own volume,
 * is the deployed one; tests also drive the store against an in-memory log and
 * the dormant disk tier against {@link LocalRedoLog}.
 */
public interface RedoLog {

    /**
     * Refuses a write before it is sequenced: {@code bound} is its append with
     * every seq and revision at their largest, so no line it could become is
     * larger. Refused writes take no seq and no revision.
     *
     * @throws ProtoException FAILED_PRECONDITION below the log's floor of
     *         durable copies, INVALID_ARGUMENT for a line over its bound
     */
    default void admit(RedoAppend bound) throws ProtoException {
    }

    /** Whether the store should replay before its next write, though it believes it is in sync. */
    default boolean wantsReplay() {
        return false;
    }

    /**
     * Whether a replay replaces the store's logged rows from the log whatever
     * the store has applied: a log replicated across members, whose replay also
     * repairs rows the maps lost.
     */
    default boolean rebuildsOnReplay() {
        return false;
    }

    /**
     * Sends one operation to the log. Calls are made in seq order, one at a
     * time (the store serializes them).
     *
     * @return completes once the log holds {@code append.getSeq()} durably at
     *         the level the append is owed, and exceptionally when that cannot
     *         happen: the log refused the append or could not force it. A failed
     *         append may or may not be in the log; the store does not apply it
     *         and replays before it writes again.
     */
    CompletableFuture<Void> append(RedoAppend append);

    /**
     * Streams the tenant's log, snapshot first and then the tail, to
     * {@code entry}, and returns once it has all been delivered.
     *
     * @param traceId the trace_id of the write that caused this replay, carried
     *        on the replay request; "" for a replay no request causes
     * @throws RuntimeException when the log cannot be read; nothing replayed
     *         so far may be taken for the whole log
     */
    void replay(String traceId, Consumer<RedoReplayEntry> entry);

    /**
     * Forgets the log's place: an append still waiting for its ack fails, and
     * the store replays before it appends again. Called when the store has lost
     * its place in the log.
     */
    void reset();

    /** Releases the log for good. */
    void close();
}
