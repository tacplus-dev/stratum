// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.store;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.grpc.Context;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;

import com.github.tacplusdev.stratum.model.s2sm.internal.grpc.clients.sys.redolog.RedoGrpcClient;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoAck;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoAppend;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoReplayEntry;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoReplayRequest;
import com.github.tacplusdev.stratum.model.types.sys.spec.Spec.Durability;

/**
 * The redo service through its generated client: one {@code Append} stream per
 * store, opened on the first append and again after it fails, and a
 * {@code Replay} per catch-up.
 *
 * <p>The redo is a {@code /system} service, so every call is a tenant to
 * {@code /system} call, routed by no field (S2S never crosses tenants,
 * tacplus-dev/tacplus#258). The tenant a write belongs to is never a field: the
 * redo reads it off this store's identity.
 */
public final class GrpcRedoLog implements RedoLog {

    private static final Logger log = LoggerFactory.getLogger(GrpcRedoLog.class);

    private static final class Pending {
        final CompletableFuture<Void> acked = new CompletableFuture<>();
        final int owed;

        Pending(int owed) {
            this.owed = owed;
        }
    }

    /**
     * How long a replay may go without an entry before it is a stall (#81):
     * cancelled and failed, so recovery retries. The longest legitimate pause
     * is the redo's: a replay opens under the tenant's log lock, which a
     * compaction holds while it rewrites the snapshot whole (write, fsync,
     * rename), and the generated client gives any single redo call 30 s
     * (RedoGrpcClient's default timeout) while a write waits at most
     * {@code write_ack_timeout_ms} (10 s by default) for the same log. A leg
     * rotation is make-before-break, so it adds no pause. Twice the client's
     * 30 s, then. A constant, not a Config field: a proto change cannot be
     * generated before it is on main (tacplus#205).
     */
    static final Duration REPLAY_IDLE_TIMEOUT = Duration.ofSeconds(60);

    private final RedoGrpcClient client;
    private final Duration replayIdleTimeout;
    private final Map<Long, Pending> pending = new ConcurrentSkipListMap<>();
    private StreamObserver<RedoAppend> stream;
    private long generation;

    public GrpcRedoLog(RedoGrpcClient client) {
        this(client, REPLAY_IDLE_TIMEOUT);
    }

    /** With another replay idle timeout: for tests, which cannot wait a minute. */
    GrpcRedoLog(RedoGrpcClient client, Duration replayIdleTimeout) {
        this.client = client;
        this.replayIdleTimeout = replayIdleTimeout;
    }

    /** The level an append is owed: unset is LOCAL, the contract's default. */
    static int owedLevel(Durability d) {
        return d == Durability.DURABILITY_UNSPECIFIED ? Durability.DURABILITY_LOCAL_VALUE : d.getNumber();
    }

    @Override
    public synchronized CompletableFuture<Void> append(RedoAppend append) {
        Pending p = new Pending(owedLevel(append.getDurability()));
        pending.put(append.getSeq(), p);
        try {
            if (stream == null) {
                stream = open(++generation);
            }
            stream.onNext(append);
        } catch (RuntimeException e) {
            pending.remove(append.getSeq());
            p.acked.completeExceptionally(e);
            dropStream(e);
        }
        return p.acked;
    }

    private StreamObserver<RedoAppend> open(long gen) {
        // trace: unrelated: one stream carries every write's append; each write's
        // trace belongs on its own RedoAppend, not on the stream's opening
        return client.append(new StreamObserver<RedoAck>() {
            @Override
            public void onNext(RedoAck ack) {
                Pending p = pending.get(ack.getSeq());
                if (p != null && ack.getLevelValue() >= p.owed) {
                    pending.remove(ack.getSeq());
                    p.acked.complete(null);
                }
            }

            @Override
            public void onError(Throwable t) {
                ended(gen, t);
            }

            @Override
            public void onCompleted() {
                ended(gen, Status.UNAVAILABLE.withDescription("the redo service closed the append stream")
                        .asRuntimeException());
            }
        });
    }

    private synchronized void ended(long gen, Throwable t) {
        if (gen == generation) {
            log.warn("redo append stream ended: {}", t.getMessage());
            stream = null;
            failPending(t);
        }
    }

    private void dropStream(Throwable cause) {
        StreamObserver<RedoAppend> s = stream;
        stream = null;
        generation++;
        failPending(cause);
        if (s != null) {
            try {
                s.onError(Status.CANCELLED.withDescription("store reset its append stream").asRuntimeException());
            } catch (RuntimeException ignored) {
                // Already broken; nothing more to release.
            }
        }
    }

    private void failPending(Throwable t) {
        for (Long seq : pending.keySet()) {
            Pending p = pending.remove(seq);
            if (p != null) {
                p.acked.completeExceptionally(t);
            }
        }
    }

    @Override
    public synchronized void reset() {
        dropStream(Status.UNAVAILABLE.withDescription("append stream reset").asRuntimeException());
    }

    @Override
    public void replay(String traceId, Consumer<RedoReplayEntry> entry) {
        CountDownLatch done = new CountDownLatch(1);
        AtomicReference<Throwable> failed = new AtomicReference<>();
        // Guards entry and abandoned: once replay has given up, no late entry
        // reaches the consumer, which the next replay starts over.
        ReentrantLock lock = new ReentrantLock();
        AtomicBoolean abandoned = new AtomicBoolean();
        AtomicLong lastProgress = new AtomicLong(System.nanoTime());
        // The call runs in a Context of its own, so giving up cancels it (every
        // leg of a rotating stream too, StreamRotation) and the redo stops.
        Context.CancellableContext call = Context.current().withCancellation();
        try {
            call.run(() -> client.replay(RedoReplayRequest.newBuilder().setTraceId(traceId).build(),
                    new StreamObserver<RedoReplayEntry>() {
                        @Override
                        public void onNext(RedoReplayEntry e) {
                            lastProgress.set(System.nanoTime());
                            lock.lock();
                            try {
                                if (!abandoned.get() && failed.get() == null) {
                                    try {
                                        entry.accept(e);
                                    } catch (RuntimeException ex) {
                                        failed.compareAndSet(null, ex);
                                    }
                                }
                            } finally {
                                lock.unlock();
                            }
                            // Applying the entry is progress too, however long it took.
                            lastProgress.set(System.nanoTime());
                        }

                        @Override
                        public void onError(Throwable t) {
                            failed.compareAndSet(null, t);
                            done.countDown();
                        }

                        @Override
                        public void onCompleted() {
                            done.countDown();
                        }
                    }));
            awaitProgress(done, lastProgress, lock, abandoned);
        } finally {
            // Ends the call however replay leaves: done, stalled, interrupted or thrown.
            lock.lock();
            try {
                abandoned.set(true);
            } finally {
                lock.unlock();
            }
            call.cancel(null);
        }
        Throwable t = failed.get();
        if (t != null) {
            throw t instanceof RuntimeException ? (RuntimeException) t : new IllegalStateException(t);
        }
    }

    /**
     * Waits for the replay to end, as long as it makes progress: no entry for
     * {@link #replayIdleTimeout} is a stall (#81), which fails UNAVAILABLE so
     * the caller's recovery (the keeper, or the write that found the store out
     * of sync) retries. Not a total deadline: a large tenant replays for as
     * long as its entries keep coming.
     */
    private void awaitProgress(CountDownLatch done, AtomicLong lastProgress, ReentrantLock lock, AtomicBoolean abandoned) {
        long idleNanos = replayIdleTimeout.toNanos();
        try {
            while (true) {
                long waited = System.nanoTime() - lastProgress.get();
                if (waited < idleNanos) {
                    if (done.await(idleNanos - waited, TimeUnit.NANOSECONDS)) {
                        return;
                    }
                    continue;
                }
                lock.lock();
                try {
                    // An entry may have arrived, or the stream ended, while this
                    // thread waited for the lock.
                    if (done.getCount() == 0) {
                        return;
                    }
                    if (System.nanoTime() - lastProgress.get() < idleNanos) {
                        continue;
                    }
                    abandoned.set(true);
                } finally {
                    lock.unlock();
                }
                log.warn("redo replay made no progress for {} ms; cancelling it", replayIdleTimeout.toMillis());
                throw Status.UNAVAILABLE.withDescription("the redo replay made no progress for "
                        + replayIdleTimeout.toMillis() + " ms").asRuntimeException();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw Status.CANCELLED.withDescription("interrupted during replay").asRuntimeException();
        }
    }

    @Override
    public synchronized void close() {
        dropStream(Status.CANCELLED.withDescription("store shutting down").asRuntimeException());
    }
}
