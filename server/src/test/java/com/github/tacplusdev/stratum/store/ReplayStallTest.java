// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.store;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import io.grpc.BindableService;
import io.grpc.Context;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.InsecureServerCredentials;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;

import com.github.tacplusdev.stratum.model.s2sm.internal.grpc.clients.sys.redolog.RedoGrpcClient;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoGrpc;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoReplayEntry;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoReplayRequest;

/**
 * A replay that makes no progress is cancelled and fails, so recovery retries
 * (#81); one whose entries keep coming is not, however long it takes in all.
 * Against a fake redo on loopback, with a short idle timeout: the shipped one
 * ({@link GrpcRedoLog#REPLAY_IDLE_TIMEOUT}) is a minute.
 */
class ReplayStallTest {
    private static final String TRACE = "Qm3xV7pLz9KwR2tYbN8sD4";
    private static final Duration IDLE = Duration.ofSeconds(1);

    private Server server;
    private ManagedChannel channel;
    private GrpcRedoLog log;

    /** A token the generated client reads its exp off, which the fake redo never checks. */
    private static String token() {
        Base64.Encoder b64 = Base64.getUrlEncoder().withoutPadding();
        return b64.encodeToString("{\"alg\":\"none\"}".getBytes(StandardCharsets.UTF_8)) + "."
                + b64.encodeToString(("{\"exp\":" + (System.currentTimeMillis() / 1000 + 3600) + "}")
                        .getBytes(StandardCharsets.UTF_8))
                + ".stub-signature";
    }

    private void start(BindableService redo) throws Exception {
        server = Grpc.newServerBuilderForPort(0, InsecureServerCredentials.create())
                .addService(redo)
                .build()
                .start();
        channel = Grpc.newChannelBuilder("127.0.0.1:" + server.getPort(), InsecureChannelCredentials.create())
                .build();
        log = new GrpcRedoLog(new RedoGrpcClient(channel, ReplayStallTest::token), IDLE);
    }

    @AfterEach
    void stop() throws Exception {
        log.close();
        channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }

    @Test
    void silentRedoMustNotBlockReplayForever() throws Exception {
        CountDownLatch cancelled = new CountDownLatch(1);
        start(new RedoGrpc.RedoImplBase() {
            @Override
            public void replay(RedoReplayRequest request, StreamObserver<RedoReplayEntry> out) {
                // A connected service that never sends an entry nor completes the stream.
                Context.current().addListener(c -> cancelled.countDown(), Runnable::run);
            }
        });

        StatusRuntimeException e = assertTimeoutPreemptively(Duration.ofSeconds(5),
                () -> assertThrows(StatusRuntimeException.class, () -> log.replay(TRACE, x -> { })),
                "a silent redo must leave replay so the keeper can retry");
        assertEquals(Status.Code.UNAVAILABLE, e.getStatus().getCode());
        assertTrue(e.getStatus().getDescription().contains("no progress"), e.getStatus().getDescription());
        assertTrue(cancelled.await(5, TimeUnit.SECONDS), "the stalled call is cancelled at the redo too");
    }

    @Test
    void slowButProgressingReplayIsNotCancelled() throws Exception {
        int count = 10;
        long gapMs = 200; // well within IDLE each time, twice IDLE in all
        start(new RedoGrpc.RedoImplBase() {
            @Override
            public void replay(RedoReplayRequest request, StreamObserver<RedoReplayEntry> out) {
                new Thread(() -> {
                    try {
                        for (int i = 1; i <= count; i++) {
                            Thread.sleep(gapMs);
                            out.onNext(RedoReplayEntry.newBuilder().setSeq(i).build());
                        }
                        out.onCompleted();
                    } catch (InterruptedException | RuntimeException ex) {
                        out.onError(Status.ABORTED.withCause(ex).asRuntimeException());
                    }
                }, "slow-redo").start();
            }
        });

        List<Long> seqs = new ArrayList<>();
        long started = System.nanoTime();
        assertTimeoutPreemptively(Duration.ofSeconds(10), () -> log.replay(TRACE, x -> seqs.add(x.getSeq())));

        assertEquals(List.of(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L), seqs);
        assertTrue(Duration.ofNanos(System.nanoTime() - started).compareTo(IDLE) > 0,
                "the replay as a whole outlasted the idle timeout");
    }
}
