// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;

import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NegotiationType;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.MetadataUtils;

import com.github.tacplusdev.stratum.hazelcast.MemberNetwork;
import com.github.tacplusdev.stratum.hazelcast.StratumMapConfig;
import com.github.tacplusdev.stratum.store.AccountingTier;
import com.github.tacplusdev.stratum.store.InMemoryRedoLog;
import com.github.tacplusdev.stratum.store.RecordStore;
import com.github.tacplusdev.stratum.model.chassis.grpcserver.Authorizer;
import com.github.tacplusdev.stratum.model.chassis.servicemanager.Auth;
import com.github.tacplusdev.stratum.model.chassis.servicemanager.Caller;
import com.github.tacplusdev.stratum.model.chassis.token.TokenWrapper;
import com.github.tacplusdev.stratum.model.s2sm.internal.grpc.servers.services.stratum.StratumAccounting;
import com.github.tacplusdev.stratum.model.s2sm.internal.grpc.servers.vservices.query.RecordMap;
import com.github.tacplusdev.stratum.model.types.services.stratum.Stratum;
import com.github.tacplusdev.stratum.model.types.services.stratum.StratumAccountingGrpc;
import com.github.tacplusdev.stratum.model.types.sys.accounting.Accounting.RpcOutcome;
import com.github.tacplusdev.stratum.model.types.sys.errors.ProtoException;
import com.github.tacplusdev.stratum.model.types.vservices.accountingrecord.Accountingrecord.AccountingRecord;
import com.github.tacplusdev.stratum.model.types.vservices.query.Query;
import com.github.tacplusdev.stratum.model.types.vservices.query.RecordMapGrpc;

/**
 * stratum#24's third acceptance criterion, over real gRPC through the generated
 * wrappers: a tenant's accounting records never land in another tenant's
 * Stratum. The instance serves tenant {@value #TID}; a record written to it
 * routed to another tenant, or naming another tenant's namespace, is refused
 * (PERMISSION_DENIED, before the handler: the tenant door of tacplus#207), and
 * QueryAccounting is held to the same door, so it reads this tenant's records
 * only, and only when routed here.
 *
 * <p>Auth is stubbed at the signature check only, as in
 * {@link TenantQueryScopeE2ETest}; the route and namespace checks are the
 * shipped path.
 */
class AccountingIsolationE2ETest {

    private static final String TID = "acme0001";
    private static final String OTHER_TID = "bbbb0001";
    private static final String TENANT = "/tenants/" + TID;
    private static final String OTHER_TENANT = "/tenants/" + OTHER_TID;

    private static HazelcastInstance hz;
    private static RecordStore store;
    private static AccountingTier tier;
    private static Server server;
    private static ManagedChannel channel;
    private static RecordMapGrpc.RecordMapBlockingStub writer;
    private static StratumAccountingGrpc.StratumAccountingBlockingStub skipper;

    private static String token(String namespace, String service) {
        Base64.Encoder b64 = Base64.getUrlEncoder().withoutPadding();
        String header = b64.encodeToString("{\"alg\":\"none\"}".getBytes(StandardCharsets.UTF_8));
        String payload = b64.encodeToString(("{\"namespace\":\"" + namespace + "\","
                + "\"sub\":\"spiffe://cav" + namespace + "/services/" + service + "\"}")
                .getBytes(StandardCharsets.UTF_8));
        return header + "." + payload + ".stub-signature";
    }

    private static Metadata bearer(String token) {
        Metadata md = new Metadata();
        md.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER), "Bearer " + token);
        return md;
    }

    private static AccountingRecord rec(String id, String namespace) {
        return AccountingRecord.newBuilder()
                .setAccountingId(id)
                .setSpiffeId("spiffe://cav" + namespace + "/services/reporter")
                .setRequestId("req-" + id)
                .setTimestampMs(System.currentTimeMillis())
                .setMethod("reporter.Reporter/Report")
                .setPrincipalSub("alice")
                .setNamespace(namespace)
                .setOutcome(RpcOutcome.RPC_OUTCOME_PERMITTED)
                .build();
    }

    @BeforeAll
    static void up() throws Exception {
        Config cfg = StratumMapConfig.build(TID, MemberNetwork.alone(new InetSocketAddress("127.0.0.1", 5701)), 1, null);
        cfg.setClusterName("stratum-accounting-e2e-" + UUID.randomUUID());
        cfg.getNetworkConfig().setPort(5951).setPortAutoIncrement(true);
        hz = Hazelcast.newHazelcastInstance(cfg);
        store = new RecordStore(hz, new StratumRecordTypes(), new InMemoryRedoLog(), Duration.ofSeconds(2));
        tier = new AccountingTier(store, 3_600_000L, 24 * 3_600_000L);
        store.catchUp();
        StratumStores stores = new StratumStores(hz);

        Authorizer authorizer = new Authorizer(sink -> { }) {
            @Override
            public TokenWrapper authorize(String fullMethod, Object request) throws ProtoException {
                String header = Authorizer.AUTH_HEADER_CTX_KEY.get();
                if (header == null || header.isEmpty()) {
                    return null;
                }
                TokenWrapper tw = TokenWrapper.parse(header.replaceFirst("^Bearer ", ""));
                Auth.recordVerifiedToken(tw);
                return tw;
            }
        };
        // The routed tid is read from the subject, the tenant door from the namespace (tacplus#202, #27).
        authorizer.setHostIdentity(TENANT, "spiffe://cav" + TENANT + "/services/stratum");
        java.util.Map<String, StratumRecordMaps.Handle> registry = new java.util.concurrent.ConcurrentHashMap<>();
        StratumAccounting.StratumAccountingHandler queries = new StratumAccounting.StratumAccountingHandler() {
            @Override
            public Stratum.QueryAccountingResponse queryAccounting(Caller caller, Stratum.QueryAccountingRequest request)
                    throws ProtoException {
                return tier.query(request);
            }
        };
        server = NettyServerBuilder.forPort(0)
                .addService(ServerInterceptors.intercept(
                        new RecordMap(new StratumRecordMaps(() -> stores, () -> store, () -> registry), authorizer),
                        Authorizer.headerCaptureInterceptor()))
                .addService(ServerInterceptors.intercept(new StratumAccounting(queries, authorizer),
                        Authorizer.headerCaptureInterceptor()))
                .build()
                .start();
        channel = NettyChannelBuilder.forTarget("localhost:" + server.getPort())
                .negotiationType(NegotiationType.PLAINTEXT).build();
        writer = RecordMapGrpc.newBlockingStub(channel)
                .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(bearer(token(TENANT, "reporter"))));
        skipper = StratumAccountingGrpc.newBlockingStub(channel)
                .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(bearer(token(TENANT, "skipper"))));
    }

    @AfterAll
    static void down() throws Exception {
        if (channel != null) channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        if (server != null) server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        if (tier != null) tier.shutdown();
        if (store != null) store.shutdown();
        if (hz != null) hz.shutdown();
    }

    private static Status.Code code(Runnable call) {
        return assertThrows(StatusRuntimeException.class, call::run).getStatus().getCode();
    }

    private static Query.InsertIfAbsentAccountingRecordRequest insert(String tid, AccountingRecord r) {
        return Query.InsertIfAbsentAccountingRecordRequest.newBuilder().setTargetTenant(tid).setItem(r).build();
    }

    private static Stratum.QueryAccountingRequest byId(String tid, String id) {
        return Stratum.QueryAccountingRequest.newBuilder().setTargetTenant(tid).setRequestId("req-" + id).build();
    }

    @Test
    void theTenantsOwnRecordIsStoredAndFound() {
        writer.insertIfAbsentAccountingRecord(insert(TID, rec("own-1", TENANT)));
        Stratum.QueryAccountingResponse r = skipper.queryAccounting(byId(TID, "own-1"));
        assertEquals(1, r.getRecordsCount());
        assertEquals(TENANT, r.getRecords(0).getNamespace());
    }

    @Test
    void aRecordRoutedToAnotherTenantIsRefusedAndNotStored() {
        assertEquals(Status.Code.PERMISSION_DENIED,
                code(() -> writer.insertIfAbsentAccountingRecord(insert(OTHER_TID, rec("routed-1", OTHER_TENANT)))));
        assertEquals(Status.Code.INVALID_ARGUMENT,
                code(() -> writer.insertIfAbsentAccountingRecord(insert("", rec("routed-2", TENANT)))));
        assertEquals(0, skipper.queryAccounting(byId(TID, "routed-1")).getRecordsCount());
        assertEquals(0, skipper.queryAccounting(byId(TID, "routed-2")).getRecordsCount());
    }

    @Test
    void aRecordNamingAnotherTenantsNamespaceIsRefusedAndNotStored() {
        assertEquals(Status.Code.PERMISSION_DENIED,
                code(() -> writer.insertIfAbsentAccountingRecord(insert(TID, rec("foreign-1", OTHER_TENANT)))));
        assertEquals(0, skipper.queryAccounting(byId(TID, "foreign-1")).getRecordsCount());
    }

    @Test
    void queryAccountingIsHeldToThisTenant() {
        writer.insertIfAbsentAccountingRecord(insert(TID, rec("door-1", TENANT)));
        assertEquals(Status.Code.PERMISSION_DENIED, code(() -> skipper.queryAccounting(byId(OTHER_TID, "door-1"))));
        assertEquals(Status.Code.INVALID_ARGUMENT, code(() -> skipper.queryAccounting(byId("", "door-1"))));
        assertEquals(1, skipper.queryAccounting(byId(TID, "door-1")).getRecordsCount());
    }
}
