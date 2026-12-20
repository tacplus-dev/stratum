// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.store;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Iterator;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;

/** A watch subscribes only in the generation its snapshot was read in. */
class ChangeFeedTest {

    private static final String TYPE = "letsencrypt.LetsEncryptCert";

    private static ChangeFeed.Committed add(long revision) {
        return new ChangeFeed.Committed(List.of(
                new ChangeFeed.Change(TYPE, "k" + revision, ChangeFeed.Kind.ADD, "/tenants/t", new byte[0], revision)));
    }

    @Test
    @Timeout(10)
    void aWatchInTheCurrentGenerationSubscribes() {
        ChangeFeed feed = new ChangeFeed();
        Iterator<ChangeFeed.Change> watch = feed.watch(TYPE, null, feed.generation(), 0);
        feed.deliver(add(1));
        assertTrue(watch.hasNext());
        assertEquals(1, watch.next().revision);
    }

    @Test
    @Timeout(10)
    void endAllEndsOpenWatchesAndLaterSubscriptionsOfOlderSnapshots() {
        ChangeFeed feed = new ChangeFeed();
        long before = feed.generation();
        Iterator<ChangeFeed.Change> open = feed.watch(TYPE, null, before, 0);
        feed.endAll("reset");
        assertEquals(before + 1, feed.generation());
        assertEquals(Status.Code.UNAVAILABLE,
                assertThrows(StatusRuntimeException.class, open::hasNext).getStatus().getCode());

        Iterator<ChangeFeed.Change> late = feed.watch(TYPE, null, before, 0);
        feed.deliver(add(2));
        assertEquals(Status.Code.UNAVAILABLE,
                assertThrows(StatusRuntimeException.class, late::hasNext).getStatus().getCode());
        assertEquals(0, feed.watchers());
    }

    private static ChangeFeed.Committed flagged(long revision, long deadlineMs) {
        return new ChangeFeed.Committed(List.of(new ChangeFeed.Change(TYPE, "k" + revision, ChangeFeed.Kind.ADD,
                "/tenants/t", new byte[0], revision, deadlineMs)));
    }

    @Test
    @Timeout(10)
    void aRowThatCanExpireAndLeavesTheHistoryUnhandedOnForcesARelist() {
        // Overflow: the flagged change at revision 1 is evicted before its deadline.
        ChangeFeed feed = new ChangeFeed(() -> 0, ChangeFeedTest::neverHeld);
        feed.deliver(flagged(1, 1000));
        for (long r = 2; r <= ChangeFeed.HISTORY + 1; r++) {
            feed.deliver(add(r));
        }
        assertTrue(feed.resumeMustRelist(TYPE, 0));
        assertTrue(!feed.resumeMustRelist(TYPE, 1), "a resume after it misses nothing");

        // endAll: the history is cleared with the flagged change still in it.
        ChangeFeed reset = new ChangeFeed(() -> 0, ChangeFeedTest::neverHeld);
        reset.deliver(add(1));
        reset.deliver(flagged(2, 1000));
        reset.endAll("reset");
        assertTrue(reset.resumeMustRelist(TYPE, 1));
        assertTrue(!reset.resumeMustRelist(TYPE, 2));
    }

    @Test
    @Timeout(10)
    void aResumeAcrossARowThatCanExpireRelistsBeforeItExpires() {
        // The row may expire before the watch runtime hands the change on.
        ChangeFeed feed = new ChangeFeed(() -> 0, ChangeFeedTest::neverHeld);
        feed.deliver(add(1));
        feed.deliver(flagged(2, 1000));
        feed.deliver(add(3));
        assertTrue(feed.resumeMustRelist(TYPE, 1));
        assertTrue(!feed.resumeMustRelist(TYPE, 2));
        assertTrue(!feed.resumeMustRelist(TYPE, 3));
    }

    /** A hold for a feed whose test reaches no deadline. */
    private static void neverHeld(long deadline) {
        throw new AssertionError("no deadline is reached in this test: " + deadline);
    }

    @Test
    @Timeout(10)
    void aWatchEndOrHistoryCutWaitsForTheFloorAndCutsOnlyWhatItHolds() {
        java.util.concurrent.atomic.AtomicLong now = new java.util.concurrent.atomic.AtomicLong(1500);
        List<Long> held = new java.util.ArrayList<>();
        ChangeFeed feed = new ChangeFeed(now::get, deadline -> {
            held.add(deadline);
            // The store's time moves on while the journal is forced.
            now.set(2500);
        });
        Iterator<ChangeFeed.Change> live = feed.watch(TYPE, null);
        feed.deliver(flagged(1, 1000));
        StatusRuntimeException ended = assertThrows(StatusRuntimeException.class, live::next);
        assertEquals(Status.Code.UNAVAILABLE, ended.getStatus().getCode());
        assertTrue(ended.getStatus().getDescription().contains("expired"), ended.getStatus().getDescription());
        assertEquals(List.of(1000L), held, "the end waited for the floor at the change's deadline");

        feed.deliver(add(2));
        feed.deliver(flagged(3, 2000));
        feed.deliver(add(4));
        now.set(1500);
        Iterator<ChangeFeed.Change> late = feed.watch(TYPE, null);
        assertEquals(List.of(1000L, 1000L), held, "the cut waited for the floor at the newest deadline reached");
        assertEquals(2, late.next().revision, "the cut took only what the floor holds");
        assertThrows(StatusRuntimeException.class, late::next, "3 expired during the hold: the watch ends on it");
        assertEquals(List.of(1000L, 1000L, 2000L), held);
        assertTrue(feed.resumeMustRelist(TYPE, 1), "3 can expire, so a resume across it relists");
    }

    /**
     * A resume is accepted by {@link ChangeFeed#resumeMustRelist} before its subscription exists. A cut made
     * in between (here by another new watch) drops the plain change 2 after the cursor, so the resume's
     * subscription must end with OUT_OF_RANGE rather than start after the cut.
     */
    @Test
    @Timeout(10)
    void aResumeWhoseCursorACutPassedBeforeItsSubscriptionRelists() {
        java.util.concurrent.atomic.AtomicLong now = new java.util.concurrent.atomic.AtomicLong(1000);
        ChangeFeed feed = new ChangeFeed(now::get, deadline -> { });
        feed.deliver(add(1));
        long generation = feed.generation();
        assertTrue(!feed.resumeMustRelist(TYPE, 1), "nothing after 1 can expire: the resume is accepted");

        feed.deliver(add(2));
        feed.deliver(flagged(3, 1500));
        feed.deliver(add(4));
        now.set(1500);
        assertEquals(4, feed.watch(TYPE, null).next().revision, "another new watch cuts through 3");

        Iterator<ChangeFeed.Change> resumed = feed.watch(TYPE, null, generation, 1);
        StatusRuntimeException ended = assertThrows(StatusRuntimeException.class, resumed::next,
                "the history no longer holds 2 and 3");
        assertEquals(Status.Code.OUT_OF_RANGE, ended.getStatus().getCode());
        assertEquals(1, feed.watchers(), "the resume did not stay subscribed");

        assertEquals(4, feed.watch(TYPE, null, generation, 3).next().revision, "a resume from the cut resumes");
        assertEquals(4, feed.watch(TYPE, null, generation, 0).next().revision, "a fresh watch is not refused");
    }

    @Test
    @Timeout(10)
    void aWatchEndOrHistoryCutTheJournalCannotKeepSaysNothingAboutExpiry() {
        ChangeFeed feed = new ChangeFeed(() -> 1500, deadline -> {
            throw new IllegalStateException("not in sync");
        });
        Iterator<ChangeFeed.Change> live = feed.watch(TYPE, null);
        feed.deliver(flagged(1, 1000));
        StatusRuntimeException ended = assertThrows(StatusRuntimeException.class, live::next);
        assertEquals(Status.Code.UNAVAILABLE, ended.getStatus().getCode());
        assertTrue(!ended.getStatus().getDescription().contains("expired"), ended.getStatus().getDescription());
        assertEquals(0, feed.watchers());

        StatusRuntimeException refused = assertThrows(StatusRuntimeException.class,
                () -> feed.watch(TYPE, null).next(), "a new watch with history to cut ends too");
        assertTrue(!refused.getStatus().getDescription().contains("expired"), refused.getStatus().getDescription());
        assertEquals(0, feed.watchers());
    }

    @Test
    @Timeout(10)
    void anInvalidClockEndsTheWatchInsteadOfHandingOn() {
        ChangeFeed feed = new ChangeFeed(() -> {
            throw new IllegalStateException("invalid store deletion clock");
        }, ChangeFeedTest::neverHeld);
        Iterator<ChangeFeed.Change> watch = feed.watch(TYPE, null);
        feed.deliver(flagged(1, 1000));
        assertEquals(Status.Code.UNAVAILABLE,
                assertThrows(StatusRuntimeException.class, watch::next).getStatus().getCode());
        assertEquals(0, feed.watchers());
        assertEquals(Status.Code.UNAVAILABLE,
                assertThrows(StatusRuntimeException.class, () -> feed.watch(TYPE, null).next()).getStatus().getCode(),
                "a new watch with history to cut ends too");
    }

    /**
     * The generated watch asks {@link ChangeFeed#deliverable} right before each delivery from its buffer
     * (stratum#89, tacplus#1303): a change buffered before its row expired is rejected once it has.
     */
    @Test
    @Timeout(10)
    void aBufferedChangeStopsBeingDeliverableWhenItsRowExpires() {
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        ChangeFeed feed = new ChangeFeed(() -> {
            if (now.get() < 0) {
                throw new IllegalStateException("invalid clock");
            }
            return now.get();
        }, ChangeFeedTest::neverHeld);
        feed.deliver(flagged(1, 1500));
        feed.deliver(add(2));
        assertTrue(feed.deliverable(TYPE, 1), "before its deadline");
        assertTrue(feed.deliverable(TYPE, 2), "no deadline");
        now.set(1499);
        assertTrue(feed.deliverable(TYPE, 1));
        now.set(1500);
        assertFalse(feed.deliverable(TYPE, 1), "at its deadline: never handed on");
        assertTrue(feed.deliverable(TYPE, 2), "a change that cannot expire still is");
        now.set(-1);
        assertFalse(feed.deliverable(TYPE, 1), "a clock that cannot tell rejects it");
        assertTrue(feed.deliverable(TYPE, 2), "and asks no clock for a change that cannot expire");
        assertTrue(feed.deliverable("other.Type", 1), "nothing of another type can expire");

        // Left the history: rejected when it may have carried a deadline, handed on otherwise.
        now.set(1000);
        for (long r = 3; r <= ChangeFeed.HISTORY + 2; r++) {
            feed.deliver(add(r));
        }
        assertFalse(feed.deliverable(TYPE, 1), "an evicted change that can expire is never handed on");
        feed.deliver(add(ChangeFeed.HISTORY + 3));
        assertTrue(feed.deliverable(TYPE, 2), "an evicted change past the cut-through carried no deadline");
        assertTrue(feed.deliverable(TYPE, ChangeFeed.HISTORY + 3));
    }

    /** One change of row {@code key}: live when {@code deadlineMs} is 0, a soft deletion expiring then otherwise. */
    private static ChangeFeed.Committed row(String key, long revision, long deadlineMs) {
        return new ChangeFeed.Committed(List.of(new ChangeFeed.Change(TYPE, key, ChangeFeed.Kind.MODIFY, "/tenants/t",
                new byte[0], revision, deadlineMs)));
    }

    /**
     * A change buffered before a later soft deletion of its type expired may hold the expired row's bytes (its
     * live write before the deletion), so it is never handed on once that deletion's deadline has passed, whatever
     * its own deadline. Per type, like a resume: conservative.
     */
    @Test
    @Timeout(10)
    void aBufferedChangeBeforeAnExpiredDeletionIsNeverHandedOn() {
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        ChangeFeed feed = new ChangeFeed(() -> {
            if (now.get() < 0) {
                throw new IllegalStateException("invalid clock");
            }
            return now.get();
        }, ChangeFeedTest::neverHeld);
        feed.deliver(row("a", 1, 0));
        feed.deliver(row("a", 2, 1500));
        feed.deliver(row("b", 3, 0));
        assertTrue(feed.deliverable(TYPE, 1), "row a's live write, before its deletion's deadline");
        now.set(1500);
        assertFalse(feed.deliverable(TYPE, 1), "row a's live bytes, buffered before its deletion expired");
        assertFalse(feed.deliverable(TYPE, 2));
        assertTrue(feed.deliverable(TYPE, 3), "a change after every expired one");
        now.set(-1);
        assertFalse(feed.deliverable(TYPE, 1), "a clock that cannot tell rejects it");
        assertTrue(feed.deliverable(TYPE, 3), "and asks no clock for a change that nothing after it can expire");

        // Two changes of the type at one revision: the one that expires decides.
        now.set(1000);
        ChangeFeed shared = new ChangeFeed(now::get, ChangeFeedTest::neverHeld);
        shared.deliver(new ChangeFeed.Committed(List.of(
                new ChangeFeed.Change(TYPE, "c", ChangeFeed.Kind.MODIFY, "/tenants/t", new byte[0], 5, 1500),
                new ChangeFeed.Change(TYPE, "d", ChangeFeed.Kind.ADD, "/tenants/t", new byte[0], 5))));
        assertTrue(shared.deliverable(TYPE, 5));
        now.set(1500);
        assertFalse(shared.deliverable(TYPE, 5));
    }

    /**
     * A change the history no longer holds falls back on the cut-through, which every way a change that may
     * expire leaves the history moves: a reset ({@link ChangeFeed#endAll}, every reign) and a cut, as well as the
     * overflow above.
     */
    @Test
    @Timeout(10)
    void aBufferedChangeIsRejectedAfterAResetOrACutDropsAnExpiringChangeAfterIt() throws Exception {
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        ChangeFeed reset = new ChangeFeed(now::get, ChangeFeedTest::neverHeld);
        reset.deliver(row("a", 1, 0));
        reset.deliver(row("a", 2, 1500));
        reset.endAll("reign");
        assertFalse(reset.deliverable(TYPE, 1), "reset before its deadline: it may expire before it is handed on");
        assertFalse(reset.deliverable(TYPE, 2));
        reset.deliver(row("b", 3, 0));
        assertTrue(reset.deliverable(TYPE, 3), "after the reset");

        ChangeFeed cut = new ChangeFeed(now::get, deadline -> { });
        cut.deliver(row("a", 1, 0));
        cut.deliver(row("a", 2, 1500));
        cut.deliver(row("b", 3, 0));
        now.set(1500);
        Iterator<ChangeFeed.Change> late = cut.watch(TYPE, null);
        assertEquals(3, late.next().revision, "the new watch cut the history through 2");
        now.set(1000);
        assertFalse(cut.deliverable(TYPE, 1), "cut: rejected whatever the clock says now");
        assertFalse(cut.deliverable(TYPE, 2));
        assertTrue(cut.deliverable(TYPE, 3));
        ((AutoCloseable) late).close();
    }

    /**
     * A snapshot item waits in the generated watch like a buffered change, and the watch asks
     * {@link ChangeFeed#itemDeliverable} right before it sends one (tacplus#1321): an expired change of the item's
     * row after the snapshot's revision (a soft deletion, or the purge of one) rejects it, since the item may be
     * that row's earlier bytes. Per row. Once a change after the snapshot that may expire has left the history,
     * every item of the type is rejected, since it may have been any row's.
     */
    @Test
    @Timeout(10)
    void aSnapshotItemIsRejectedOnceALaterChangeOfItsRowHasExpired() {
        var now = new java.util.concurrent.atomic.AtomicLong(1000);
        ChangeFeed feed = new ChangeFeed(() -> {
            if (now.get() < 0) {
                throw new IllegalStateException("invalid clock");
            }
            return now.get();
        }, ChangeFeedTest::neverHeld);
        feed.deliver(row("a", 1, 1500));
        feed.deliver(row("a", 2, 0));
        feed.deliver(row("b", 3, 1500));
        assertTrue(feed.itemDeliverable(TYPE, "b", 1), "b's deletion after the snapshot, before its deadline");
        now.set(1500);
        assertFalse(feed.itemDeliverable(TYPE, "b", 1), "b's deletion after the snapshot has expired");
        assertTrue(feed.itemDeliverable(TYPE, "b", 3), "a snapshot that read the deletion: its stamp decides");
        assertTrue(feed.itemDeliverable(TYPE, "a", 1),
                "a's expired change is the snapshot's own state, and a's change after it cannot expire");
        assertTrue(feed.itemDeliverable(TYPE, "c", 1), "another row's expiry does not reject it");
        now.set(-1);
        assertFalse(feed.itemDeliverable(TYPE, "b", 1), "a clock that cannot tell rejects it");
        assertTrue(feed.itemDeliverable(TYPE, "a", 1), "and asks no clock for a row with no later change that expires");

        now.set(1000);
        ChangeFeed reset = new ChangeFeed(now::get, ChangeFeedTest::neverHeld);
        reset.deliver(row("a", 1, 0));
        reset.deliver(row("b", 2, 1500));
        reset.endAll("reign");
        assertFalse(reset.itemDeliverable(TYPE, "a", 1), "a dropped change after the snapshot may have been a's");
        assertTrue(reset.itemDeliverable(TYPE, "a", 2), "a snapshot after it");
    }
}
