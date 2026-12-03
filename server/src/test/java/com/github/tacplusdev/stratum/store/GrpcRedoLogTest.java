// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.store;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ClientInterceptors;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.InsecureServerCredentials;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.stub.StreamObserver;

import com.github.tacplusdev.stratum.model.chassis.key.ImmutableKey;
import com.github.tacplusdev.stratum.model.chassis.key.KeyHelpers;
import com.github.tacplusdev.stratum.model.chassis.serviceconnection.RouteTenant;
import com.github.tacplusdev.stratum.model.chassis.token.TokenWrapper;
import com.github.tacplusdev.stratum.model.s2sm.internal.grpc.clients.sys.redolog.RedoGrpcClient;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoGrpc;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoAck;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoAppend;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoChange;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoKey;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoOp;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoReplayEntry;
import com.github.tacplusdev.stratum.model.types.sys.redolog.RedoOuterClass.RedoReplayRequest;
import com.github.tacplusdev.stratum.model.types.sys.spec.Spec.Durability;

/**
 * GrpcRedoLog through the generated client, against a fake redo on loopback:
 * the redo is a {@code /system} service (tacplus-dev/tacplus#258, #54), so
 * neither the append nor the replay is routed to a tenant. Their messages have
 * no tenant to name: tacplus 2.7 reserves the field (#57); the redo reads the
 * tenant off the caller's identity.
 */
class GrpcRedoLogTest {

    /** A fake redo: records what it receives, acks each append LOCAL, replays one entry. */
    private static final class FakeRedo extends RedoGrpc.RedoImplBase {
        final List<RedoAppend> appends = new CopyOnWriteArrayList<>();
        final List<RedoReplayRequest> replays = new CopyOnWriteArrayList<>();

        @Override
        public StreamObserver<RedoAppend> append(StreamObserver<RedoAck> acks) {
            return new StreamObserver<>() {
                @Override
                public void onNext(RedoAppend a) {
                    appends.add(a);
                    acks.onNext(RedoAck.newBuilder().setSeq(a.getSeq()).setLevel(Durability.DURABILITY_LOCAL).build());
                }

                @Override
                public void onError(Throwable t) {
                }

                @Override
                public void onCompleted() {
                    acks.onCompleted();
                }
            };
        }

        @Override
        public void replay(RedoReplayRequest request, StreamObserver<RedoReplayEntry> out) {
            replays.add(request);
            out.onNext(RedoReplayEntry.newBuilder().setSeq(1).build());
            out.onCompleted();
        }
    }

    /** Records each call's route tenant (RouteTenant.CALL_OPTION), "" when it has none. */
    private static final class RouteRecorder implements ClientInterceptor {
        final List<String> routes = new CopyOnWriteArrayList<>();

        @Override
        public <Q, R> ClientCall<Q, R> interceptCall(MethodDescriptor<Q, R> method, CallOptions options, Channel next) {
            String route = options.getOption(RouteTenant.CALL_OPTION);
            routes.add(method.getBareMethodName() + ":" + (route == null ? "" : route));
            return next.newCall(method, options);
        }
    }

    private final FakeRedo redo = new FakeRedo();
    private final RouteRecorder recorder = new RouteRecorder();
    private Server server;
    private ManagedChannel channel;
    private GrpcRedoLog log;

    @BeforeEach
    void start() throws Exception {
        server = Grpc.newServerBuilderForPort(0, InsecureServerCredentials.create())
                .addService(redo)
                .build()
                .start();
        channel = Grpc.newChannelBuilder("127.0.0.1:" + server.getPort(), InsecureChannelCredentials.create())
                .build();
        log = new GrpcRedoLog(new RedoGrpcClient(ClientInterceptors.intercept(channel, recorder), GrpcRedoLogTest::token));
    }

    /**
     * A caller token that parses: since tacplus 2.7 the generated client opens
     * each stream as a rotating one (tacplus#322) and reads its token's exp; the
     * fake redo has no rotating sibling, so the client falls back to the plain
     * method.
     */
    static String token() {
        TokenWrapper tok = TokenWrapper.create()
                .setIssuer("kernel")
                .setSubType("service")
                .setSubject("stratum")
                .setNamespace("/tenants/tenanta1")
                .setExpiration(System.currentTimeMillis() / 1000 + 300);
        try {
            tok.sign(ImmutableKey.from(KeyHelpers.newEd25519Key()));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
        return tok.getBase64();
    }

    /** The calls the redo's own methods were made as: every one routed to no tenant. */
    void assertRoutedToNoTenant(String method) {
        assertTrue(recorder.routes.contains(method + ":"), "the call reached the redo: " + recorder.routes);
        assertTrue(recorder.routes.stream().allMatch(r -> r.endsWith(":")),
                "a /system call is routed to no tenant: " + recorder.routes);
    }

    @AfterEach
    void stop() throws Exception {
        log.close();
        channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }

    @Test
    void appendNamesNoTenant() throws Exception {
        log.append(RedoAppend.newBuilder()
                .setSeq(1)
                .addChanges(RedoChange.newBuilder().setRecordType("t")
                        .setKey(RedoKey.newBuilder().setStringKey("k")).setOp(RedoOp.REDO_OP_PUT))
                .setDurability(Durability.DURABILITY_LOCAL)
                .build()).get(5, TimeUnit.SECONDS);

        assertEquals(1, redo.appends.size());
        assertRoutedToNoTenant("Append");
    }

    @Test
    void replayNamesNoTenant() {
        List<RedoReplayEntry> entries = new ArrayList<>();
        log.replay(entries::add);

        assertEquals(1, entries.size());
        assertEquals(List.of(RedoReplayRequest.getDefaultInstance()), redo.replays);
        assertRoutedToNoTenant("Replay");
    }
}
