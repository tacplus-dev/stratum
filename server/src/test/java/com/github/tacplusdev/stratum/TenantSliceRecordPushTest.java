// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.ArrayList;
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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.google.protobuf.ByteString;
import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NegotiationType;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;

import com.github.tacplusdev.stratum.hazelcast.MemberNetwork;
import com.github.tacplusdev.stratum.hazelcast.StratumMapConfig;
import com.github.tacplusdev.stratum.model.chassis.backoff.Backoff;
import com.github.tacplusdev.stratum.model.chassis.collection.CollectionRuntime;
import com.github.tacplusdev.stratum.model.chassis.configpush.ConfigPushFeed;
import com.github.tacplusdev.stratum.model.chassis.configpush.ConfigPushPublisher;
import com.github.tacplusdev.stratum.model.types.sys.configpush.ConfigPushGrpc;
import com.github.tacplusdev.stratum.model.types.sys.configpush.Configpush.ConfigPushAck;
import com.github.tacplusdev.stratum.model.types.sys.configpush.Configpush.ConfigPushFrame;
import com.github.tacplusdev.stratum.model.types.sys.configpush.Configpush.ConfigPushOutcome;
import com.github.tacplusdev.stratum.model.types.sys.configpush.Configpush.ConfigPushSlice;
import com.github.tacplusdev.stratum.model.types.sys.configpush.Configpush.TenantSliceRecord;
import com.github.tacplusdev.stratum.model.types.vservices.query.Query;
import com.github.tacplusdev.stratum.store.InMemoryRedoLog;
import com.github.tacplusdev.stratum.store.RecordStore;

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

        long put(int field, ByteString value) throws Exception {
            return plane.putTenantSliceRecord(null, Query.PutTenantSliceRecordRequest.newBuilder()
                    .setItem(TenantSliceRecord.newBuilder().setSliceField(field).setValue(value))
                    .setTargetTenant(TID)
                    .build()).getRevision();
        }

        long delete(int field) throws Exception {
            return plane.deleteTenantSliceRecord(null, Query.DeleteTenantSliceRecordRequest.newBuilder()
                    .setSliceField(field)
                    .setTargetTenant(TID)
                    .build()).getRevision();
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

    @BeforeEach
    void up() throws Exception {
        kernel = new FakeKernel();
        Server server = NettyServerBuilder.forPort(0).addService(kernel).build().start();
        closers.add(() -> server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS));
        channel = NettyChannelBuilder.forTarget("localhost:" + server.getPort())
                .negotiationType(NegotiationType.PLAINTEXT).build();
        closers.add(() -> channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS));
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
        long revision = m.put(KERNEL_FIELD, settings);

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
        long first = m.put(KERNEL_FIELD, ByteString.copyFromUtf8("v1"));
        start(m, publisher());
        assertEquals(first, only(kernel.next()).getVersion());

        long second = m.put(KERNEL_FIELD, ByteString.copyFromUtf8("v2"));
        ConfigPushFrame update = kernel.next();
        assertTrue(update.hasVersion(), update.toString());
        assertEquals(KERNEL_FIELD, update.getVersion().getSlice().getSliceField());
        assertEquals(second, update.getVersion().getSlice().getVersion());
        assertEquals(ByteString.copyFromUtf8("v2"), update.getVersion().getSlice().getValue());

        long gone = m.delete(KERNEL_FIELD);
        ConfigPushFrame removal = kernel.next();
        assertTrue(removal.hasVersion(), removal.toString());
        assertEquals(gone, removal.getVersion().getSlice().getVersion());
        assertTrue(removal.getVersion().getSlice().getAbsent(), "a deleted slice is pushed absent");
    }

    /**
     * A restart replays the tenant from the redo and the feed sends the snapshot
     * again, at the slice's own revision: a member that has written nothing since
     * it started still pushes what the store holds.
     */
    @Test
    void aRestartedStoreSendsTheSnapshotAgain() throws Exception {
        InMemoryRedoLog redo = new InMemoryRedoLog();
        Member before = member(redo);
        ByteString settings = ByteString.copyFromUtf8("kernel-tenant-settings-v2");
        before.put(KERNEL_FIELD, ByteString.copyFromUtf8("kernel-tenant-settings-v1"));
        long revision = before.put(KERNEL_FIELD, settings);
        before.close();

        Member after = member(redo);
        start(after, publisher());

        ConfigPushSlice s = only(kernel.next());
        assertEquals(KERNEL_FIELD, s.getSliceField());
        assertEquals(settings, s.getValue());
        assertEquals(revision, s.getVersion(), "the replayed slice keeps its revision");
    }
}
