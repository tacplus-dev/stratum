// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;

import com.github.tacplusdev.stratum.model.chassis.grpcserver.Authorizer;
import com.github.tacplusdev.stratum.model.chassis.servicemanager.Caller;
import com.github.tacplusdev.stratum.model.s2sm.internal.grpc.servers.services.stratum.StratumConfigStateService;
import com.github.tacplusdev.stratum.model.types.services.stratum.Helpers;
import com.github.tacplusdev.stratum.model.types.services.stratum.Stratum;
import com.github.tacplusdev.stratum.model.types.services.stratum.StratumConfigStateServiceGrpc;
import com.github.tacplusdev.stratum.model.types.sys.errors.ProtoException;

class StratumSetConfigRefusedTest {

    private static final Stratum.Config REQUEST = Stratum.Config.newBuilder()
            .setWriteAckTimeoutMs(750).setHazelcastMemoryMb(512).build();
    private static final String REFUSAL =
            "SetConfig: the root holds fleet deployment config, written only in-process by pipeline apply"
                    + " or boot install, never over the network";

    private Server server;
    private ManagedChannel channel;

    @AfterEach
    void down() throws InterruptedException {
        if (channel != null) channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        if (server != null) server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }

    @Test
    void localJournalRequiresASupportingServer() throws Exception {
        var handler = new StratumHandler(null);
        var configured = REQUEST.toBuilder().setLocalJournal(Stratum.LocalJournal.newBuilder()
                .setDiskDir("/synthetic").setMaxLineBytes(8192).setMaxCheckpointBytes(65536)).build();
        var empty = REQUEST.toBuilder().setLocalJournal(Stratum.LocalJournal.getDefaultInstance()).build();

        var state = handler.getStratumConfigStateGrpcImpl();
        var before = state.getConfig(null);
        var environment = Helpers.configFromEnvVar(java.util.Map.of()).build();
        for (var input : java.util.List.of(REQUEST, configured, empty)) {
            var typed = Helpers.configDefaults(input).build();
            var cfg = Helpers.mergeConfig(environment, typed).build();
            assertEquals(input.hasLocalJournal(), cfg.hasLocalJournal());
            if (!input.hasLocalJournal()) {
                Helpers.validateConfig(cfg);
                continue;
            }
            if (input == empty) {
                assertThrows(ProtoException.class, () -> Helpers.validateConfig(cfg));
            } else {
                Helpers.validateConfig(cfg);
                assertEquals(input.getLocalJournal(), cfg.getLocalJournal());
            }
            var refused = assertThrows(IllegalStateException.class, () -> handler.handleSliceWriterConfig(cfg));
            assertEquals("local_journal requires a Stratum build with local journal support", refused.getMessage());
            assertEquals(before, state.getConfig(null));
        }
    }

    @Test
    void handlerRefusesSetConfig() throws ProtoException {
        var handler = new StratumHandler(null).getStratumConfigStateGrpcImpl();
        Stratum.Config before = handler.getConfig(null);

        ProtoException e = assertThrows(ProtoException.class, () -> handler.setConfig(null, REQUEST));
        assertEquals(ProtoException.PERMISSION_DENIED, e.getCode(), e.getMessage());
        assertEquals(REFUSAL, e.getMessage());
        Stratum.Config after = handler.getConfig(null);
        assertEquals(before, after);
        assertNotEquals(REQUEST, after);
    }

    @Test
    void generatedServiceRefusesBeforeHandler() throws Exception {
        AtomicBoolean called = new AtomicBoolean();
        var handler = new StratumConfigStateService.StratumConfigStateServiceHandler() {
            @Override
            public Stratum.Config getConfig(Caller caller) {
                throw new AssertionError("unexpected getConfig");
            }

            @Override
            public Stratum.Config setConfig(Caller caller, Stratum.Config request) {
                called.set(true);
                return request;
            }

            @Override
            public void watchConfig(Caller caller, StreamObserver<Stratum.Config> observer) {
                throw new AssertionError("unexpected watchConfig");
            }
        };
        server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .addService(new StratumConfigStateService(handler, new Authorizer(sink -> { })))
                .build().start();
        channel = NettyChannelBuilder.forAddress("127.0.0.1", server.getPort()).usePlaintext().build();
        var stub = StratumConfigStateServiceGrpc.newBlockingStub(channel);

        StatusRuntimeException e = assertThrows(StatusRuntimeException.class, () -> stub.setConfig(REQUEST));
        assertEquals(Status.Code.PERMISSION_DENIED, e.getStatus().getCode());
        assertEquals(REFUSAL, e.getStatus().getDescription());
        assertFalse(called.get());
    }
}
