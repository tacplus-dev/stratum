// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.store;

import java.io.Serializable;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;

import io.grpc.Status;

/**
 * This member's view of committed writes, per record type: what Watch serves.
 *
 * <p>Fed only with writes the store has applied, which it does only once the
 * journal acked them at the level they were owed, so a watcher never sees a write
 * that is not durable at its declared level (and never sees one that was
 * refused). The sequencer publishes each applied operation once, in commit
 * order, and every member, itself included, delivers it here
 * ({@link RecordStore}); revisions therefore arrive in increasing order.
 *
 * <p>Each type keeps its last {@link #HISTORY} changes, so a watcher resuming
 * from a revision this member has seen gets every change after it. One older
 * than that is answered OUT_OF_RANGE by the generated watch runtime, and the
 * caller re-watches from 0 (snapshot, then changes).
 *
 * <p>A change whose row is a soft deletion that expires (stratum#89, decision
 * D5: a hidden row never comes back) carries its deadline, and this feed never
 * hands it on at or after it: a subscription that reaches it then ends, and the
 * history is cut after the newest such change. Like every other decision that
 * hides a row, neither happens before the journal holds a clock floor at or past
 * the deadline ({@code hold}), so a restart with the wall clock behind the
 * deadline does not show the row again. A resume across any change that
 * can expire relists instead ({@link #resumeMustRelist}), and so does one
 * whose cursor a cut passed before its subscription was made. A
 * live watch's drain normally takes a change as it is committed, so this mostly
 * catches changes taken late (a replay); what the generated watch runtime has
 * already buffered it checks again before each delivery ({@link #deliverable}).
 */
public final class ChangeFeed {

    /** Changes kept per record type for watchers that resume. */
    public static final int HISTORY = 4096;

    public enum Kind { ADD, MODIFY, DELETE }

    /** One entry's committed change. */
    public static final class Change implements Serializable {
        private static final long serialVersionUID = 1L;
        public final String type;
        public final String mapKey;
        public final Kind kind;
        /** The row's owning namespace ((spec.store_namespace)). */
        public final String namespace;
        /** The row after the change, or the deleted row for a DELETE, protobuf-encoded. */
        public final byte[] row;
        public final long revision;
        /** When {@link #row}, a soft deletion, expires (the store's time); 0 when it never does. */
        public final long deadlineMs;

        public Change(String type, String mapKey, Kind kind, String namespace, byte[] row, long revision) {
            this(type, mapKey, kind, namespace, row, revision, 0);
        }

        public Change(String type, String mapKey, Kind kind, String namespace, byte[] row, long revision,
                      long deadlineMs) {
            this.deadlineMs = deadlineMs;
            this.type = type;
            this.mapKey = mapKey;
            this.kind = kind;
            this.namespace = namespace;
            this.row = row;
            this.revision = revision;
        }
    }

    /** One applied operation's changes, as the sequencer publishes them. */
    public static final class Committed implements Serializable {
        private static final long serialVersionUID = 1L;
        public final List<Change> changes;
        /** Set instead of changes when the rows were rebuilt: every watch ends. */
        public final boolean reset;

        public Committed(List<Change> changes) {
            this(changes, false);
        }

        public Committed(List<Change> changes, boolean reset) {
            this.changes = List.copyOf(changes);
            this.reset = reset;
        }
    }

    private final Map<String, Deque<Change>> history = new HashMap<>();
    private final Map<String, Long> lastRevision = new HashMap<>();
    /** Per type, the newest expired change the history was cut after. */
    private final Map<String, Long> cutThrough = new HashMap<>();
    /** The store's time (D5), read only for a change that carries a deadline. */
    private final LongSupplier clock;
    /** Returns once the journal holds a clock floor of at least the deadline it is given, or throws. */
    private final LongConsumer hold;
    private final List<Subscription> subscriptions = new CopyOnWriteArrayList<>();
    /** Advanced by every {@link #endAll}. Guarded by this. */
    private long generation;

    /** A feed none of whose changes carries a deadline. */
    public ChangeFeed() {
        this(System::currentTimeMillis, deadline -> {
            throw new IllegalStateException("this feed's changes carry no deadline");
        });
    }

    /**
     * {@code clock} is the store's time, which a change's deadline is measured in. {@code hold} returns once
     * the journal holds a clock floor of at least the deadline it is given, and throws when it cannot: the feed
     * calls it, never holding its own lock, before a watch end or a history cut acts on that deadline.
     */
    public ChangeFeed(LongSupplier clock, LongConsumer hold) {
        this.clock = clock;
        this.hold = hold;
    }

    /** Delivers an applied operation to this member's watchers. */
    public void deliver(Committed op) {
        synchronized (this) {
            for (Change c : op.changes) {
                Deque<Change> h = history.computeIfAbsent(c.type, t -> new ArrayDeque<>());
                if (h.size() == HISTORY) {
                    dropped(h.removeFirst());
                }
                h.addLast(c);
                lastRevision.merge(c.type, c.revision, Math::max);
            }
            for (Subscription s : subscriptions) {
                for (Change c : op.changes) {
                    s.offer(c);
                }
            }
        }
    }

    /**
     * The last revision of {@code type} this member has delivered, 0 for none: a
     * watch snapshot taken after reading it misses nothing the feed delivers
     * later.
     */
    public synchronized long lastRevision(String type) {
        return lastRevision.getOrDefault(type, 0L);
    }

    /**
     * Every change of {@code type} held to {@code namespace} (any namespace when
     * null): the retained history first, then each change as it is delivered.
     * The iterator blocks for the next change; closing it, or interrupting the
     * thread reading it, ends it.
     */
    public Iterator<Change> watch(String type, String namespace) {
        return subscribe(type, namespace, false, 0, 0);
    }

    /**
     * A new subscription, which first cuts {@code type}'s history after its newest change past its deadline.
     * The cut waits for {@link #hold} at that deadline, taken outside this feed's lock so no delivery waits on
     * the journal, and then cuts only changes whose deadline it holds: one that expires meanwhile stays, and
     * the subscription's own check ends it ({@link Subscription#next}). With {@code checkGeneration}, a
     * subscription for a snapshot older than the last {@link #endAll} ends at once. A resume from
     * {@code fromRevision} (0: none) below the type's cut-through ends at once with OUT_OF_RANGE: a cut, or an
     * overflow or reset past a change that can expire, has dropped changes after it.
     */
    private Iterator<Change> subscribe(String type, String namespace, boolean checkGeneration, long generation,
                                       long fromRevision) {
        Subscription s = new Subscription(type, namespace);
        long held;
        synchronized (this) {
            if (checkGeneration && generation != this.generation) {
                s.end(RESET_WHY);
                return s;
            }
            try {
                held = newestExpiredDeadline(type);
            } catch (RuntimeException invalidClock) {
                s.end("the store's clock cannot tell which changes expired; watch again");
                return s;
            }
        }
        if (held > 0) {
            try {
                hold.accept(held);
            } catch (RuntimeException notHeld) {
                // Says nothing about expiry: the journal does not keep it.
                s.end(NOT_HELD_WHY);
                return s;
            }
        }
        synchronized (this) {
            if (checkGeneration && generation != this.generation) {
                s.end(RESET_WHY);
                return s;
            }
            cutThrough(type, held);
            if (fromRevision > 0 && fromRevision < cutThrough.getOrDefault(type, 0L)) {
                // resumeMustRelist ran before this subscription existed, and the history has since
                // dropped changes after the cursor.
                s.end(Status.Code.OUT_OF_RANGE, "this watch's resume revision is older than the change history;"
                        + " request a fresh snapshot from revision zero");
                return s;
            }
            for (Change c : history.getOrDefault(type, new ArrayDeque<>())) {
                s.offer(c);
            }
            subscriptions.add(s);
        }
        return s;
    }

    private static final String RESET_WHY = "the change feed was reset after this watch's snapshot; watch again";
    private static final String NOT_HELD_WHY = "this watch cannot go on now; watch again";

    /**
     * Whether a watch of {@code type} resuming after {@code fromRevision} must
     * relist (OUT_OF_RANGE) rather than resume: it would cross a change whose row
     * can expire, expired yet or not. Such a change is not handed on once its row
     * has expired, and it may expire before the watch runtime hands it on, which
     * would leave the watcher keeping the row it last saw. Per type, so a change
     * in one namespace relists every namespace's resumes: conservative.
     */
    public synchronized boolean resumeMustRelist(String type, long fromRevision) {
        if (fromRevision < cutThrough.getOrDefault(type, 0L)) {
            return true;
        }
        for (Change c : history.getOrDefault(type, new ArrayDeque<>())) {
            if (c.deadlineMs > 0 && c.revision > fromRevision) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the change of {@code type} at {@code revision}, taken from this feed and buffered since, may still
     * be handed to a watcher: the generated watch asks right before each delivery, replays from its buffer
     * included, and a change this rejects ends that watcher's stream with the relist signal. False once the
     * store's time has reached the deadline of any change of the type at or after it, or when the store's clock
     * cannot tell: a change buffered before a soft deletion expired may hold the expired row's bytes (an earlier,
     * live write of the row), and the watcher must not get them after the deadline. Per type, like
     * {@link #resumeMustRelist}: conservative. A change at or below the type's cut-through is rejected too: every
     * overflow, reset and cut of a change that may carry a deadline moves it, so a deadline that has left the
     * history still rejects every change before it.
     *
     * <p>It does not wait for the journal's floor ({@code hold}): rejecting reveals nothing, and the relist's
     * snapshot hides the row only as every read does, once the floor holds (D5).
     */
    public synchronized boolean deliverable(String type, long revision) {
        if (revision <= cutThrough.getOrDefault(type, 0L)) {
            return false;
        }
        Deque<Change> h = history.get(type);
        if (h == null) {
            return true;
        }
        long now = 0;
        for (Iterator<Change> it = h.descendingIterator(); it.hasNext(); ) {
            Change c = it.next();
            if (c.revision < revision) {
                break;
            }
            if (c.deadlineMs > 0) {
                if (now == 0) {
                    try {
                        now = clock.getAsLong();
                    } catch (RuntimeException invalidClock) {
                        return false;
                    }
                }
                if (now >= c.deadlineMs) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * The feed's part of the check on a snapshot item (tacplus#1321), the row of {@code type} at {@code mapKey}
     * as a snapshot read it, whose watch resumes after {@code revision}: false once the store's time has reached
     * the deadline of a change of that row after {@code revision} (a soft deletion, or the purge or delete of one),
     * or when the store's clock cannot tell, since the item may be that row's earlier bytes. False too when the
     * type's cut-through is past {@code revision}: a change after the snapshot that may expire has left the
     * history, and it may have been this row's. The store asks it only for a row that has changed since the
     * snapshot read it, and judges the row's stamp itself ({@link RecordStore#itemDeliverable}). Per row, unlike
     * {@link #deliverable}: an item is the row's state, not a change, so only that row's later changes can make
     * it expired bytes.
     */
    public synchronized boolean itemDeliverable(String type, String mapKey, long revision) {
        if (cutThrough.getOrDefault(type, 0L) > revision) {
            return false;
        }
        Deque<Change> h = history.get(type);
        if (h == null) {
            return true;
        }
        long now = 0;
        for (Iterator<Change> it = h.descendingIterator(); it.hasNext(); ) {
            Change c = it.next();
            if (c.revision <= revision) {
                break;
            }
            if (c.deadlineMs > 0 && c.mapKey.equals(mapKey)) {
                if (now == 0) {
                    try {
                        now = clock.getAsLong();
                    } catch (RuntimeException invalidClock) {
                        return false;
                    }
                }
                if (now >= c.deadlineMs) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * A change leaves the history unhanded-on for good (an overflow, {@link #endAll}). One whose row
     * can expire is then treated as expired, so a resume from before it relists. Called holding this.
     */
    private void dropped(Change c) {
        if (c.deadlineMs > 0) {
            cutThrough.merge(c.type, c.revision, Math::max);
        }
    }

    /** The latest deadline in {@code type}'s history that the store's time has reached, 0 for none. Called holding this. */
    private long newestExpiredDeadline(String type) {
        long now = 0;
        long newest = 0;
        for (Change c : history.getOrDefault(type, new ArrayDeque<>())) {
            if (c.deadlineMs > 0) {
                if (now == 0) {
                    now = clock.getAsLong();
                }
                if (now >= c.deadlineMs) {
                    newest = Math.max(newest, c.deadlineMs);
                }
            }
        }
        return newest;
    }

    /**
     * Cuts {@code type}'s history after its newest change whose deadline is at most {@code held}, a deadline
     * the store's time has reached and the journal's floor holds (0: none). Called holding this.
     */
    private void cutThrough(String type, long held) {
        Deque<Change> h = history.get(type);
        if (h == null || held == 0) {
            return;
        }
        Change newest = null;
        for (Change c : h) {
            if (c.deadlineMs > 0 && c.deadlineMs <= held) {
                newest = c;
            }
        }
        if (newest == null) {
            return;
        }
        while (h.removeFirst() != newest) {
            // Everything up to the expired change goes, so a resume from before it relists.
        }
        cutThrough.merge(type, newest.revision, Math::max);
    }

    /**
     * How many times every watch was ended. A watch reads it before its
     * snapshot and subscribes with {@link #watch(String, String, long, long)}.
     */
    public synchronized long generation() {
        return generation;
    }

    /**
     * {@link #watch(String, String)} for a snapshot read after
     * {@link #generation()} returned {@code generation}. If every watch was
     * ended since, the snapshot may hold what that dropped, so this watch is
     * ended too. {@code fromRevision} is the watch's resume cursor (0 for a
     * fresh watch): one that the history has dropped changes after since
     * {@link #resumeMustRelist} accepted it ends with OUT_OF_RANGE. Only the
     * cursor of the watch whose request creates the subscription is checked:
     * the generated runtime shares one subscription per scope.
     */
    public Iterator<Change> watch(String type, String namespace, long generation, long fromRevision) {
        return subscribe(type, namespace, true, generation, fromRevision);
    }

    /**
     * Ends every watch. Called when this member may have missed a committed
     * operation, so no watcher waits on a stream with a hole in it: each one
     * re-watches, from its last revision or from a snapshot.
     */
    public void endAll(String why) {
        List<Subscription> ended;
        synchronized (this) {
            ended = new ArrayList<>(subscriptions);
            generation++;
            history.values().forEach(h -> h.forEach(this::dropped));
            history.clear();
        }
        for (Subscription s : ended) {
            s.end(why);
        }
    }

    /** Watches currently open on this member. */
    public int watchers() {
        return subscriptions.size();
    }

    private static final Change END = new Change("", "", Kind.DELETE, "", new byte[0], -1);

    private final class Subscription implements Iterator<Change>, AutoCloseable {
        private final String type;
        private final String namespace;
        private final LinkedBlockingQueue<Change> queue = new LinkedBlockingQueue<>();
        private volatile String endedWhy;
        private volatile Status.Code endedCode = Status.Code.UNAVAILABLE;
        private Change next;

        Subscription(String type, String namespace) {
            this.type = type;
            this.namespace = namespace;
        }

        void offer(Change c) {
            if (c.type.equals(type) && (namespace == null || namespace.equals(c.namespace))) {
                queue.add(c);
            }
        }

        void end(String why) {
            end(Status.Code.UNAVAILABLE, why);
        }

        void end(Status.Code code, String why) {
            endedCode = code;
            endedWhy = why;
            subscriptions.remove(this);
            queue.add(END);
        }

        @Override
        public boolean hasNext() {
            if (next != null) {
                return true;
            }
            try {
                Change c = queue.poll(Long.MAX_VALUE, TimeUnit.MILLISECONDS);
                if (c == END) {
                    queue.add(END);
                    if (endedWhy != null && !endedWhy.isEmpty()) {
                        throw Status.fromCode(endedCode).withDescription(endedWhy).asRuntimeException();
                    }
                    return false;
                }
                next = c;
                return true;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                close();
                throw Status.CANCELLED.withDescription("watch closed").asRuntimeException();
            }
        }

        @Override
        public Change next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            Change c = next;
            next = null;
            if (c.deadlineMs > 0) {
                String why = null;
                boolean expired = false;
                try {
                    expired = clock.getAsLong() >= c.deadlineMs;
                } catch (RuntimeException invalidClock) {
                    why = "the store's clock cannot tell whether a row in this watch expired; watch again";
                }
                if (expired) {
                    // Too late to hand on: its row is hidden now, and the watcher relists. The end
                    // reveals the expiry, so it waits for the journal to keep it. No delivery
                    // waits: hold is called outside the feed's lock.
                    try {
                        hold.accept(c.deadlineMs);
                        why = "a row in this watch expired before it was delivered; watch again";
                    } catch (RuntimeException notHeld) {
                        // Says nothing about expiry: the journal does not keep it.
                        why = NOT_HELD_WHY;
                    }
                }
                if (why != null) {
                    synchronized (ChangeFeed.this) {
                        // Under the feed's lock, so no change is offered between the two.
                        queue.clear();
                        end(why);
                    }
                    throw Status.UNAVAILABLE.withDescription(why).asRuntimeException();
                }
            }
            return c;
        }

        @Override
        public void close() {
            if (endedWhy == null) {
                end("");
            }
        }
    }
}
