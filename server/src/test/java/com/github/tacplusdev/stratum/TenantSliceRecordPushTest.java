// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.bouncycastle.asn1.x509.SubjectPublicKeyInfo;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.google.protobuf.ByteString;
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
import io.grpc.stub.StreamObserver;

import com.github.tacplusdev.stratum.hazelcast.MemberNetwork;
import com.github.tacplusdev.stratum.hazelcast.StratumMapConfig;
import com.github.tacplusdev.stratum.model.chassis.backoff.Backoff;
import com.github.tacplusdev.stratum.model.chassis.collection.CollectionRuntime;
import com.github.tacplusdev.stratum.model.chassis.configpush.ConfigPushFeed;
import com.github.tacplusdev.stratum.model.chassis.configpush.ConfigPushPublisher;
import com.github.tacplusdev.stratum.model.chassis.grpcserver.Authorizer;
import com.github.tacplusdev.stratum.model.chassis.key.ImmutableKey;
import com.github.tacplusdev.stratum.model.chassis.key.KeyHelpers;
import com.github.tacplusdev.stratum.model.chassis.token.TokenWrapper;
import com.github.tacplusdev.stratum.model.s2sm.internal.grpc.servers.services.stratum.SliceWriter;
import com.github.tacplusdev.stratum.model.types.generated.entitlements.Entitlements.TokenEntitlements;
import com.github.tacplusdev.stratum.model.types.services.stratum.SliceWriterGrpc;
import com.github.tacplusdev.stratum.model.types.services.stratum.SliceWriterGrpc.SliceWriterBlockingStub;
import com.github.tacplusdev.stratum.model.types.sys.configpush.ConfigPushGrpc;
import com.github.tacplusdev.stratum.model.types.sys.configpush.Configpush;
import com.github.tacplusdev.stratum.model.types.sys.configpush.Configpush.ConfigPushAck;
import com.github.tacplusdev.stratum.model.types.sys.configpush.Configpush.ConfigPushFrame;
import com.github.tacplusdev.stratum.model.types.sys.configpush.Configpush.ConfigPushOutcome;
import com.github.tacplusdev.stratum.model.types.sys.configpush.Configpush.ConfigPushSlice;
import com.github.tacplusdev.stratum.model.types.sys.configpush.Configpush.TenantSliceRecord;
import com.github.tacplusdev.stratum.model.types.sys.jwk.JwkOuterClass.Jwk;
import com.github.tacplusdev.stratum.model.types.sys.key.KeyOuterClass.KeyType;
import com.github.tacplusdev.stratum.model.types.sys.spec.Spec.Durability;
import com.github.tacplusdev.stratum.model.types.vservices.query.Query;
import com.github.tacplusdev.stratum.store.InMemoryRedoLog;
import com.github.tacplusdev.stratum.store.RecordStore;
import com.github.tacplusdev.stratum.store.TenantSliceWriter;

/**
 * stratum#62: a tenant's Stratum pushes the kernel its sign-in settings. A
 * configpush.TenantSliceRecord written for field 1 (kernel's registered
 * tenant_slice_field) through the generated write surface reaches a fake
 * kernel's configpush.ConfigPush as a snapshot, then each newer version, a
 * delete as {@code absent}, and the snapshot again after a restart.
 *
 * <p>This is the generated feed (tacplus#927) over the generated
 * StratumRecordMaps, wired as the generated ServiceManager wires it: the
 * ConfigPushFeed watches {@code watchTenantSliceRecordChanges} with no caller,
 * routed to the instance's own tid, and feeds the ConfigPushPublisher, whose
 * Push stream goes over real gRPC to the owner. The wire itself is tacplus's
 * and is covered by its cross-test/config-push.
 */
class TenantSliceRecordPushTest {

    private static final String TID = "acme0001";
    private static final String TENANT = "/tenants/acme";
    private static final String CREATE = "STRATUM_SLICE_WRITER_CREATE_TENANT_SLICE_RECORD";
    private static final String UPDATE = "STRATUM_SLICE_WRITER_UPDATE_TENANT_SLICE_RECORD";
    private static final String DELETE = "STRATUM_SLICE_WRITER_DELETE_TENANT_SLICE_RECORD";
    private static final String GET = "STRATUM_SLICE_WRITER_GET_TENANT_SLICE_RECORD";
    private static final int KERNEL_FIELD = 1;

    /** kernel's ConfigPush, faked: records each frame and acks each slice ACCEPTED. */
    static final class FakeKernel extends ConfigPushGrpc.ConfigPushImplBase {
        final BlockingQueue<ConfigPushFrame> frames = new LinkedBlockingQueue<>();
        final List<StreamObserver<ConfigPushAck>> streams = new ArrayList<>();

        @Override
        public StreamObserver<ConfigPushFrame> push(StreamObserver<ConfigPushAck> acks) {
            synchronized (streams) {
                streams.add(acks);
            }
            return new StreamObserver<>() {
                @Override
                public void onNext(ConfigPushFrame frame) {
                    frames.add(frame);
                    List<ConfigPushSlice> slices = frame.hasSnapshot()
                            ? frame.getSnapshot().getSlicesList() : List.of(frame.getVersion().getSlice());
                    for (ConfigPushSlice s : slices) {
                        acks.onNext(ConfigPushAck.newBuilder().setSliceField(s.getSliceField())
                                .setVersion(s.getVersion()).setOutcome(ConfigPushOutcome.CONFIG_PUSH_OUTCOME_ACCEPTED)
                                .build());
                    }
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

        ConfigPushFrame next() throws InterruptedException {
            ConfigPushFrame f = frames.poll(20, TimeUnit.SECONDS);
            assertNotNull(f, "kernel received no frame");
            return f;
        }
    }

    /** One member of the tenant's Stratum: its store over a redo, and the generated plane over it. */
    static final class Member implements AutoCloseable {
        final HazelcastInstance hz;
        final RecordStore store;
        final StratumRecordMaps plane;

        Member(InMemoryRedoLog redo) throws Exception {
            Config cfg = StratumMapConfig.build(TID, MemberNetwork.alone(new InetSocketAddress("127.0.0.1", 5701)), 1, null);
            cfg.setClusterName("stratum-configpush-" + UUID.randomUUID());
            cfg.getNetworkConfig().setPort(5871).setPortAutoIncrement(true);
            hz = Hazelcast.newHazelcastInstance(cfg);
            store = new RecordStore(hz, new StratumRecordTypes(), redo, Duration.ofSeconds(2));
            store.catchUp();
            StratumStores stores = new StratumStores(hz);
            Map<String, StratumRecordMaps.Handle> registry = new ConcurrentHashMap<>();
            plane = new StratumRecordMaps(() -> stores, () -> store, () -> registry);
        }

        Query.GetTenantSliceRecordResponse get() {
            return plane.getTenantSliceRecord(null, Query.GetTenantSliceRecordRequest.newBuilder()
                    .setSliceField(KERNEL_FIELD).setTargetTenant(TID).build());
        }

        /** The generated ServiceManager's feed, as it wires it: no caller, routed to the instance's own tid. */
        ConfigPushFeed feed(ConfigPushPublisher publisher) {
            return new ConfigPushFeed(publisher, () -> {
                CollectionRuntime.WatchSource<TenantSliceRecord, Query.TenantSliceRecordWatchChange> src =
                        plane.watchTenantSliceRecordChanges(null,
                                Query.WatchTenantSliceRecordChangesRequest.newBuilder().setTargetTenant(TID).build());
                Iterator<Query.TenantSliceRecordWatchChange> changes = src.changes == null ? null : src.changes.get();
                return new ConfigPushFeed.Source(src.snapshot, src.revision, changes == null ? null : new Iterator<>() {
                    @Override
                    public boolean hasNext() {
                        return changes.hasNext();
                    }

                    @Override
                    public ConfigPushFeed.Change next() {
                        Query.TenantSliceRecordWatchChange c = changes.next();
                        return new ConfigPushFeed.Change(c.getItem(), c.getRevision(),
                                c.getType() == Query.RecordChangeType.RECORD_CHANGE_TYPE_DELETE);
                    }
                });
            }, Backoff.THREAD_SLEEPER);
        }

        private boolean closed;

        @Override
        public void close() {
            if (!closed) {
                closed = true;
                store.shutdown();
                hz.shutdown();
            }
        }
    }

    private final List<AutoCloseable> closers = new ArrayList<>();
    private final ScheduledExecutorService clock = Executors.newSingleThreadScheduledExecutor();
    private FakeKernel kernel;
    private ManagedChannel channel;

    private ImmutableKey key;
    private SliceWriterBlockingStub writer;
    private volatile Member activeMember;
    private final AtomicInteger handlerCalls = new AtomicInteger();

    @BeforeEach
    void up() throws Exception {
        kernel = new FakeKernel();
        key = ImmutableKey.from(KeyHelpers.newEd25519Key());
        byte[] publicKey = SubjectPublicKeyInfo.getInstance(key.getPublicKey().getEncoded()).getPublicKeyData().getBytes();
        Jwk jwk = Jwk.newBuilder().setKid(key.getProto().getId()).setAlg(key.getAlg())
                .setKty(KeyType.KEY_TYPE_OKP).setCrv("Ed25519")
                .setX(Base64.getUrlEncoder().withoutPadding().encodeToString(publicKey)).build();
        Authorizer auth = new Authorizer(sink -> sink.update(Map.of(jwk.getKid(), jwk)));
        auth.setHostIdentity(TENANT, "spiffe://cav/tenants/" + TID + "/services/stratum");
        SliceWriter.registerMethodAuth(auth);
        SliceWriter wrapper = new SliceWriter(new TenantSliceWriter(() -> {
            handlerCalls.incrementAndGet();
            return activeMember.store;
        }), auth);
        Server server = NettyServerBuilder.forPort(0).addService(kernel)
                .addService(ServerInterceptors.intercept(wrapper, Authorizer.headerCaptureInterceptor()))
                .build().start();
        closers.add(() -> server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS));
        channel = NettyChannelBuilder.forTarget("localhost:" + server.getPort())
                .negotiationType(NegotiationType.PLAINTEXT).build();
        closers.add(() -> channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS));
        writer = client(TENANT, "", CREATE, UPDATE, DELETE, GET);
    }

    private SliceWriterBlockingStub client(String namespace, String actor, String... grants) {
        TokenWrapper token = TokenWrapper.create().setIssuer("kernel").setAudience("stratum")
                .setSubject("alice").setPrincipal("alice").setSubType("user").setNamespace(namespace)
                .setAct(actor).setExpiration(System.currentTimeMillis() / 1000 + 3600);
        token.setServiceEntitlements(TokenEntitlements.newBuilder().addAllGrants(List.of(grants)).build());
        token.sign(key);
        Metadata headers = new Metadata();
        headers.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER), "Bearer " + token.getBase64());
        return SliceWriterGrpc.newBlockingStub(channel).withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));
    }

    private static TenantSliceRecord item(ByteString value) {
        return TenantSliceRecord.newBuilder().setSliceField(KERNEL_FIELD).setValue(value).build();
    }

    private static Configpush.CreateTenantSliceRecordRequest createRequest(ByteString value) {
        return Configpush.CreateTenantSliceRecordRequest.newBuilder().setItem(item(value)).setTargetTenant(TID).build();
    }

    private long create(ByteString value) {
        var ack = writer.createTenantSliceRecord(createRequest(value));
        assertEquals(Durability.DURABILITY_LOCAL, ack.getDurability());
        assertTrue(ack.getRevision() > 0);
        return ack.getRevision();
    }

    private long update(ByteString value, long expectedRevision) {
        var ack = writer.updateTenantSliceRecord(Configpush.UpdateTenantSliceRecordRequest.newBuilder()
                .setItem(item(value)).setExpectedRevision(expectedRevision).setTargetTenant(TID).build());
        assertEquals(Durability.DURABILITY_LOCAL, ack.getDurability());
        return ack.getRevision();
    }

    private static void refuses(Status.Code code, Runnable call) {
        assertEquals(code, assertThrows(StatusRuntimeException.class, call::run).getStatus().getCode());
    }

    @AfterEach
    void down() throws Exception {
        for (int i = closers.size() - 1; i >= 0; i--) {
            closers.get(i).close();
        }
        clock.shutdownNow();
    }

    /** The publisher the ServiceManager holds: kernel's field to kernel, its stream on kernel's channel. */
    private ConfigPushPublisher publisher() {
        ConfigPushPublisher p = new ConfigPushPublisher(Map.of(KERNEL_FIELD, "kernel"),
                (owner, acks) -> ConfigPushGrpc.newStub(channel).push(acks),
                (task, delay) -> clock.schedule(task, delay.toMillis(), TimeUnit.MILLISECONDS));
        closers.add(p);
        return p;
    }

    private Member member(InMemoryRedoLog redo) throws Exception {
        Member m = new Member(redo);
        closers.add(m);
        activeMember = m;
        return m;
    }

    private ConfigPushFeed start(Member m, ConfigPushPublisher publisher) {
        ConfigPushFeed feed = m.feed(publisher);
        closers.add(feed);
        feed.start();
        return feed;
    }

    private static ConfigPushSlice only(ConfigPushFrame snapshot) {
        assertTrue(snapshot.hasSnapshot(), "a stream opens with a snapshot: " + snapshot);
        assertEquals(1, snapshot.getSnapshot().getSlicesCount(), snapshot.toString());
        return snapshot.getSnapshot().getSlices(0);
    }

    @Test
    void aSliceWrittenForField1ReachesKernelAsASnapshot() throws Exception {
        Member m = member(new InMemoryRedoLog());
        ByteString settings = ByteString.copyFromUtf8("kernel-tenant-settings-v1");
        long revision = create(settings);
        var stored = m.get();
        assertEquals(revision, stored.getRevision());
        assertEquals(item(settings), stored.getItem());

        start(m, publisher());

        ConfigPushSlice s = only(kernel.next());
        assertEquals(KERNEL_FIELD, s.getSliceField());
        assertEquals(settings, s.getValue());
        assertEquals(revision, s.getVersion(), "the snapshot carries the store's revision of the write");
        assertFalse(s.getAbsent());
    }

    @Test
    void eachNewerVersionFollowsAndADeleteArrivesAbsent() throws Exception {
        Member m = member(new InMemoryRedoLog());
        long first = create(ByteString.copyFromUtf8("v1"));
        start(m, publisher());
        assertEquals(first, only(kernel.next()).getVersion());

        long second = update(ByteString.copyFromUtf8("v2"), first);
        assertTrue(second > first);
        assertEquals(item(ByteString.copyFromUtf8("v2")), m.get().getItem());
        ConfigPushFrame update = kernel.next();
        assertTrue(update.hasVersion(), update.toString());
        assertEquals(KERNEL_FIELD, update.getVersion().getSlice().getSliceField());
        assertEquals(second, update.getVersion().getSlice().getVersion());
        assertEquals(ByteString.copyFromUtf8("v2"), update.getVersion().getSlice().getValue());

        var deleted = writer.deleteTenantSliceRecord(Configpush.DeleteTenantSliceRecordRequest.newBuilder()
                .setSliceField(KERNEL_FIELD).setExpectedRevision(second).setTargetTenant(TID).build());
        long gone = deleted.getRevision();
        assertTrue(gone > second);
        assertEquals(Durability.DURABILITY_LOCAL, deleted.getDurability());
        ConfigPushFrame removal = kernel.next();
        assertTrue(removal.hasVersion(), removal.toString());
        assertEquals(gone, removal.getVersion().getSlice().getVersion());
        assertTrue(removal.getVersion().getSlice().getAbsent(), "a deleted slice is pushed absent");
    }

    @Test
    void failedWritesLeaveTheStoredSliceAtItsAckedRevision() throws Exception {
        Member m = member(new InMemoryRedoLog());
        ByteString v1 = ByteString.copyFromUtf8("v1");
        ByteString v2 = ByteString.copyFromUtf8("v2");
        refuses(Status.Code.NOT_FOUND, () -> update(v2, 1));
        long revision = create(v1);
        refuses(Status.Code.ALREADY_EXISTS, () -> create(v2));
        var update = Configpush.UpdateTenantSliceRecordRequest.newBuilder().setTargetTenant(TID)
                .setItem(item(v2)).setExpectedRevision(revision).build();
        var delete = Configpush.DeleteTenantSliceRecordRequest.newBuilder().setTargetTenant(TID)
                .setSliceField(KERNEL_FIELD).setExpectedRevision(revision).build();
        // 3 was the retired REMOTE level (tacplus#1275): an undefined level is refused before the handler.
        refuses(Status.Code.INVALID_ARGUMENT, () -> writer.updateTenantSliceRecord(
                update.toBuilder().setDurabilityValue(3).build()));
        refuses(Status.Code.INVALID_ARGUMENT, () -> writer.updateTenantSliceRecord(
                update.toBuilder().clearExpectedRevision().build()));
        refuses(Status.Code.INVALID_ARGUMENT, () -> writer.deleteTenantSliceRecord(
                delete.toBuilder().clearExpectedRevision().build()));
        refuses(Status.Code.ABORTED, () -> writer.updateTenantSliceRecord(
                update.toBuilder().setExpectedRevision(revision + 1).build()));
        refuses(Status.Code.ABORTED, () -> writer.deleteTenantSliceRecord(
                delete.toBuilder().setExpectedRevision(revision + 1).build()));
        var stored = m.get();
        assertEquals(revision, stored.getRevision());
        assertEquals(item(v1), stored.getItem());
    }

    /**
     * The writer's own read gives the slice and the revision an Update or Delete must name;
     * a write that names any other revision is ABORTED and changes nothing (tacplus#1275).
     */
    @Test
    void getGivesTheRevisionAWriteMustNameAndAStaleOneIsAborted() throws Exception {
        Member m = member(new InMemoryRedoLog());
        var get = Configpush.GetTenantSliceRecordRequest.newBuilder()
                .setSliceField(KERNEL_FIELD).setTargetTenant(TID).build();
        refuses(Status.Code.NOT_FOUND, () -> writer.getTenantSliceRecord(get));
        ByteString v1 = ByteString.copyFromUtf8("v1");
        ByteString v2 = ByteString.copyFromUtf8("v2");
        long first = create(v1);
        var read = writer.getTenantSliceRecord(get);
        assertEquals(item(v1), read.getItem());
        assertEquals(first, read.getRevision());

        long second = update(v2, read.getRevision());
        assertTrue(second > first);
        refuses(Status.Code.ABORTED, () -> update(ByteString.copyFromUtf8("lost"), first));
        var delete = Configpush.DeleteTenantSliceRecordRequest.newBuilder()
                .setSliceField(KERNEL_FIELD).setTargetTenant(TID);
        refuses(Status.Code.ABORTED, () -> writer.deleteTenantSliceRecord(delete.setExpectedRevision(first).build()));
        read = writer.getTenantSliceRecord(get);
        assertEquals(item(v2), read.getItem());
        assertEquals(second, read.getRevision());
        var plane = m.get();
        assertEquals(plane.getItem(), read.getItem(), "the writer reads what the S2S plane reads");
        assertEquals(plane.getRevision(), read.getRevision());

        long gone = writer.deleteTenantSliceRecord(delete.setExpectedRevision(second).build()).getRevision();
        assertTrue(gone > second);
        refuses(Status.Code.NOT_FOUND, () -> writer.getTenantSliceRecord(get));
        refuses(Status.Code.NOT_FOUND, () -> writer.deleteTenantSliceRecord(delete.setExpectedRevision(second).build()));
    }

    @Test
    void onlyADirectCallerInThisTenantWithTheExactGrantReachesTheHandler() throws Exception {
        member(new InMemoryRedoLog());
        var request = createRequest(ByteString.copyFromUtf8("settings"));
        var own = client(TENANT, "", CREATE);
        for (String namespace : List.of("/tenants/other", "/tenants", "/system")) {
            refuses(Status.Code.PERMISSION_DENIED, () -> client(namespace, "", CREATE).createTenantSliceRecord(request));
        }
        for (String grant : List.of("STRATUM_ANY", "STRATUM_WRITE_ANY")) {
            refuses(Status.Code.PERMISSION_DENIED, () -> client(TENANT, "", grant).createTenantSliceRecord(request));
        }
        refuses(Status.Code.PERMISSION_DENIED, () -> client(TENANT, "skipper", CREATE).createTenantSliceRecord(request));
        refuses(Status.Code.PERMISSION_DENIED, () -> own.createTenantSliceRecord(
                request.toBuilder().setTargetTenant("other001").build()));
        assertEquals(0, handlerCalls.get());

        assertTrue(own.createTenantSliceRecord(request).getRevision() > 0);
        refuses(Status.Code.PERMISSION_DENIED, () -> own.deleteTenantSliceRecord(
                Configpush.DeleteTenantSliceRecordRequest.newBuilder().setTargetTenant(TID).setSliceField(KERNEL_FIELD)
                        .setExpectedRevision(1).build()));
        refuses(Status.Code.PERMISSION_DENIED, () -> own.getTenantSliceRecord(
                Configpush.GetTenantSliceRecordRequest.newBuilder().setTargetTenant(TID).setSliceField(KERNEL_FIELD).build()));
        assertEquals(1, handlerCalls.get());
    }

    /**
     * A restart replays the tenant from its journal and the feed sends the snapshot
     * again, at the slice's own revision: a member that has written nothing since
     * it started still pushes what the store holds.
     */
    @Test
    void aRestartedStoreSendsTheSnapshotAgain() throws Exception {
        InMemoryRedoLog redo = new InMemoryRedoLog();
        Member before = member(redo);
        ByteString settings = ByteString.copyFromUtf8("kernel-tenant-settings-v2");
        long created = create(ByteString.copyFromUtf8("kernel-tenant-settings-v1"));
        long revision = update(settings, created);
        before.close();

        Member after = member(redo);
        start(after, publisher());

        ConfigPushSlice s = only(kernel.next());
        assertEquals(KERNEL_FIELD, s.getSliceField());
        assertEquals(settings, s.getValue());
        assertEquals(revision, s.getVersion(), "the replayed slice keeps its revision");
    }
}
