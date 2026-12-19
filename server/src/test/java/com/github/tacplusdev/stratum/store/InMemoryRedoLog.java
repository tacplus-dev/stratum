// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.store;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

import io.grpc.Status;

import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoAppend;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoChange;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoOp;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoReplayEntry;
import com.github.tacplusdev.stratum.model.types.sys.spec.Spec.Durability;

/**
 * A tenant's log in memory, for the store's tests: an append's seq must be
 * exactly one past the log's last and MEMORY is refused, as in the journal, and
 * the log can carry a compacted snapshot (which the local journal does not yet
 * write). Its REMOTE refusal is never reached: the store refuses REMOTE before
 * it appends. A test can make it unreachable, and hold its acks: an append is
 * then in the log but its ack waits for {@link #releaseAcks}.
 */
public final class InMemoryRedoLog implements RedoLog {

    private final List<RedoReplayEntry> snapshot = new ArrayList<>();
    private final List<RedoReplayEntry> log = new ArrayList<>();
    private final List<CompletableFuture<Void>> held = new ArrayList<>();
    private final List<CompletableFuture<Void>> open = new ArrayList<>();
    private final List<String> appendTraces = new ArrayList<>();
    private final List<String> replayTraces = new ArrayList<>();
    private boolean reachable = true;
    private boolean holdAcks;
    int appends;
    int replays;

    public synchronized void setReachable(boolean reachable) {
        this.reachable = reachable;
        if (!reachable) {
            failOpen(Status.UNAVAILABLE.withDescription("redo unreachable").asRuntimeException());
        }
    }

    public synchronized void holdAcks(boolean hold) {
        this.holdAcks = hold;
    }

    synchronized void cancelHeldAck() {
        held.get(0).cancel(false);
    }

    /** Acks every held append, in seq order. */
    public synchronized void releaseAcks() {
        for (CompletableFuture<Void> f : held) {
            f.complete(null);
        }
        open.removeAll(held);
        held.clear();
    }

    /** Seeds the compacted snapshot, as compaction would have left it. */
    synchronized void seedSnapshot(long seq, RedoChange... changes) {
        snapshot.add(RedoReplayEntry.newBuilder().setSeq(seq).setFromSnapshot(true)
                .addAllChanges(List.of(changes)).build());
    }

    /** Seeds a tail entry, as an earlier store would have appended it. */
    synchronized void seedTail(long seq, RedoChange... changes) {
        log.add(RedoReplayEntry.newBuilder().setSeq(seq).addAllChanges(List.of(changes)).build());
    }

    /**
     * Folds the tail's operations up to seq {@code upto} into the snapshot, as
     * a compacting log does: one PUT per live entry, at the last seq folded; an
     * entry deleted inside the fold leaves nothing, its revision included. The
     * store must not rely on the newest operation staying unfolded, so a test
     * may fold it.
     */
    synchronized void compact(long upto) {
        Map<List<Object>, RedoChange> live = new LinkedHashMap<>();
        long seq = 0;
        for (RedoReplayEntry e : snapshot) {
            seq = Math.max(seq, e.getSeq());
            e.getChangesList().forEach(c -> live.put(List.of(c.getRecordType(), c.getKey()), c));
        }
        while (!log.isEmpty() && log.get(0).getSeq() <= upto) {
            RedoReplayEntry e = log.remove(0);
            seq = e.getSeq();
            for (RedoChange c : e.getChangesList()) {
                if (c.getOp() == RedoOp.REDO_OP_DELETE) {
                    live.remove(List.of(c.getRecordType(), c.getKey()));
                } else {
                    live.put(List.of(c.getRecordType(), c.getKey()), c);
                }
            }
        }
        snapshot.clear();
        for (RedoChange c : live.values()) {
            snapshot.add(RedoReplayEntry.newBuilder().setSeq(seq).setFromSnapshot(true).addChanges(c).build());
        }
    }

    synchronized long lastSeq() {
        long last = 0;
        for (RedoReplayEntry e : snapshot) last = Math.max(last, e.getSeq());
        for (RedoReplayEntry e : log) last = Math.max(last, e.getSeq());
        return last;
    }

    synchronized List<RedoReplayEntry> tail() {
        return List.copyOf(log);
    }

    /** The trace_id of every append received, in order. */
    synchronized List<String> appendTraces() {
        return List.copyOf(appendTraces);
    }

    /** The trace_id of every replay asked for, in order. */
    synchronized List<String> replayTraces() {
        return List.copyOf(replayTraces);
    }

    @Override
    public synchronized CompletableFuture<Void> append(RedoAppend a) {
        appends++;
        appendTraces.add(a.getTraceId());
        CompletableFuture<Void> f = new CompletableFuture<>();
        if (!reachable) {
            f.completeExceptionally(Status.UNAVAILABLE.withDescription("redo unreachable").asRuntimeException());
            return f;
        }
        if (a.getDurability() == Durability.DURABILITY_MEMORY) {
            f.completeExceptionally(Status.INVALID_ARGUMENT.withDescription("MEMORY is never appended").asRuntimeException());
            return f;
        }
        if (a.getDurability() == Durability.DURABILITY_REMOTE) {
            f.completeExceptionally(Status.FAILED_PRECONDITION.withDescription("no second site yet").asRuntimeException());
            return f;
        }
        if (a.getSeq() != lastSeq() + 1) {
            f.completeExceptionally(Status.FAILED_PRECONDITION
                    .withDescription("seq " + a.getSeq() + " does not follow " + lastSeq()).asRuntimeException());
            return f;
        }
        log.add(RedoReplayEntry.newBuilder().setSeq(a.getSeq()).addAllChanges(a.getChangesList()).build());
        open.add(f);
        if (holdAcks) {
            held.add(f);
        } else {
            open.remove(f);
            f.complete(null);
        }
        return f;
    }

    @Override
    public void replay(String traceId, Consumer<RedoReplayEntry> entry) {
        List<RedoReplayEntry> all;
        synchronized (this) {
            replays++;
            replayTraces.add(traceId);
            if (!reachable) {
                throw Status.UNAVAILABLE.withDescription("redo unreachable").asRuntimeException();
            }
            all = new ArrayList<>(snapshot);
            all.addAll(log);
        }
        all.forEach(entry);
    }

    @Override
    public synchronized void reset() {
        failOpen(Status.UNAVAILABLE.withDescription("append stream reset").asRuntimeException());
    }

    private void failOpen(RuntimeException e) {
        for (CompletableFuture<Void> f : open) {
            f.completeExceptionally(e);
        }
        open.clear();
        held.clear();
    }

    @Override
    public void close() {
        reset();
    }
}
