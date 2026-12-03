// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.function.Function;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.grpc.stub.StreamObserver;

import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;

import com.github.tacplusdev.stratum.hazelcast.MemberNetwork;
import com.github.tacplusdev.stratum.hazelcast.StratumMapConfig;
import com.github.tacplusdev.stratum.store.AccountingTier;
import com.github.tacplusdev.stratum.store.GrpcRedoLog;
import com.github.tacplusdev.stratum.store.RecordStore;
import com.github.tacplusdev.stratum.model.s2sm.ServiceManager;
import com.github.tacplusdev.stratum.model.chassis.collection.CollectionRuntime;
import com.github.tacplusdev.stratum.model.types.services.kernel.Kernel;
import com.github.tacplusdev.stratum.model.types.services.stratum.Stratum;
import com.github.tacplusdev.stratum.model.types.services.stratum.Helpers;
import com.github.tacplusdev.stratum.model.chassis.servicemanager.Caller;
import com.github.tacplusdev.stratum.model.chassis.token.TokenWrapper;
import com.github.tacplusdev.stratum.model.types.sys.errors.ProtoException;
import com.github.tacplusdev.stratum.model.types.sys.x509.X509;

/**
 * StratumHandler brings the tenant's record store up and wires it to the
 * generated record plane.
 *
 * <p>The store is built once, on the first config (or the plane's lazy init):
 * the Hazelcast member, the record store over the redo service's generated
 * client, and a keeper thread that replays the tenant from the redo whenever
 * this member is the sequencer and does not hold its place in the log — at
 * start, after it takes over from a sequencer that left, and after a write
 * whose ack never came. Until the first replay finishes the plane answers
 * UNAVAILABLE.
 *
 * <p>A later config never rebuilds the store: its rows are memory, and tearing
 * the member down would turn a config change into a replay. The ack timeout and
 * the accounting windows apply at once; hazelcast_memory_mb at the next start.
 *
 * <p>The store's accounting records (stratum#24) are hot in their map for the
 * hot window, then in the sequencer's in-memory Lucene index until their
 * retention ends: the {@link AccountingTier}, swept by its own thread, and
 * searched by StratumAccounting.QueryAccounting.
 *
 * <p>The members to join are not in that Config, which is the same for every
 * tenant: they are this tenant's own StratumTenantConfig.seed_members, read from
 * kernel's ConfigState.tenant_configs when the member starts (stratum#26).
 */
public class StratumHandler extends StratumVServiceBase {

    private static final Logger log = LoggerFactory.getLogger(StratumHandler.class);

    /** The longest the keeper waits between replay attempts while the redo is unreachable. */
    private static final long MAX_REPLAY_BACKOFF_MS = 30_000;
    /** The accounting sweep runs every tenth of the hot window, within these bounds. */
    private static final long MIN_SWEEP_MS = 1_000;
    private static final long MAX_SWEEP_MS = 60_000;

    private final ServiceManager sm;
    private volatile Stratum.Config config;
    // volatile: the record plane reads these from gRPC threads on every call.
    private volatile RecordStore store;
    private volatile StratumStores stores;
    private volatile AccountingTier accounting;
    // The forwards to the other members' ports, opened once: a retried start reuses them.
    private MemberNetwork network;
    private Thread keeper;
    private Thread sweeper;
    private StratumRecordMaps recordMaps;

    public StratumHandler(ServiceManager sm) {
        this.sm = sm;
    }

    // -----------------------------------------------------------------------
    // StratumVServiceBase — vservice wiring
    // -----------------------------------------------------------------------

    /**
     * The one record plane implementation, shared by both caller surfaces.
     * Created once: the handle registry lives in the instance, so returning a
     * fresh one per surface would give each surface its own set of query ids.
     */
    @Override
    protected synchronized StratumRecordMaps provideRecordPlane() {
        if (store == null) {
            applyConfig(Helpers.configDefaults(Stratum.Config.getDefaultInstance()).build());
        }
        if (recordMaps == null) {
            // Suppliers, not captured references, so the plane sees the store once
            // it is up. The query registry is a Hazelcast map: a handle opened on one
            // member is served by whichever member the client fails over to.
            recordMaps = new StratumRecordMaps(() -> stores, () -> store,
                    () -> store.hazelcast().getMap(StratumMapConfig.RECORD_QUERIES_MAP));
        }
        return recordMaps;
    }

    @Override
    protected void handleConfig(Stratum.Config cfg) throws Exception {
        applyConfig(cfg);
    }

    @Override
    public void handleStratumConfigStateConfig(Stratum.Config cfg) throws Exception {
        applyConfig(cfg);
    }

    @Override
    public void handleStratumStateConfig(Stratum.Config cfg) throws Exception {
        // StratumState has no config singleton; nothing to do.
    }

    @Override
    public com.github.tacplusdev.stratum.model.s2sm.internal.grpc.servers.services.stratum.StratumStateService.StratumStateServiceHandler getStratumStateGrpcImpl() {
        return new com.github.tacplusdev.stratum.model.s2sm.internal.grpc.servers.services.stratum.StratumStateService.StratumStateServiceHandler() {};
    }

    /**
     * QueryAccounting: this tenant's accounting records, hot and indexed alike,
     * answered on the sequencer ({@link AccountingTier#query}). The generated
     * wrapper admits only the tenant's own Skipper, routed to this tenant.
     */
    @Override
    public com.github.tacplusdev.stratum.model.s2sm.internal.grpc.servers.services.stratum.StratumAccounting.StratumAccountingHandler getStratumAccountingGrpcImpl() {
        return new com.github.tacplusdev.stratum.model.s2sm.internal.grpc.servers.services.stratum.StratumAccounting.StratumAccountingHandler() {
            @Override
            public Stratum.QueryAccountingResponse queryAccounting(Caller caller, Stratum.QueryAccountingRequest request)
                    throws ProtoException {
                if (accounting == null) {
                    provideRecordPlane();
                }
                // The request goes to the sequencer whole, its trace_id with it.
                return accounting.query(request);
            }
        };
    }

    @Override
    public com.github.tacplusdev.stratum.model.s2sm.internal.grpc.servers.services.stratum.StratumConfigStateService.StratumConfigStateServiceHandler getStratumConfigStateGrpcImpl() {
        return new com.github.tacplusdev.stratum.model.s2sm.internal.grpc.servers.services.stratum.StratumConfigStateService.StratumConfigStateServiceHandler() {
            @Override
            public Stratum.Config getConfig(Caller caller) throws ProtoException {
                Stratum.Config cfg = config;
                return cfg != null ? cfg : Stratum.Config.getDefaultInstance();
            }
            @Override
            public Stratum.Config setConfig(Caller caller, Stratum.Config request) throws ProtoException {
                try {
                    applyConfig(request);
                } catch (RuntimeException e) {
                    throw new ProtoException(ProtoException.INTERNAL, e.getMessage());
                }
                return request;
            }
            @Override
            public void watchConfig(Caller caller, StreamObserver<Stratum.Config> responseObserver) throws ProtoException {
                Stratum.Config cfg = config;
                if (cfg != null) responseObserver.onNext(cfg);
                responseObserver.onCompleted();
            }
        };
    }

    /**
     * Hazelcast seed members: {@code tenant}'s StratumTenantConfig.seed_members, one
     * "host:5001" entry per member of its store (its member port), rendered by the
     * operator from the StatefulSet's stable per-pod DNS. A single member or a dev
     * run names itself (127.0.0.1). Kernel keys ConfigState.tenant_configs by the
     * tenant's namespace (/tenants/&lt;name&gt;), never by the tid this instance's
     * identity names, and pins a tenant's Stratum to its own tenant's entry
     * (kernel#34): the one entry delivered is this tenant's, and it is taken
     * without a lookup (stratum#50). More than one names no tenant (a caller
     * pinned as /system, which a tenant's Stratum never is), so it is refused,
     * never picked: a member joins only its own tenant's members. None, the
     * member refuses to start ({@link MemberNetwork#through}): there is no
     * multicast fallback.
     *
     * @param tenant        this instance's tenant (its tid), for the log only
     * @param tenantConfigs the TenantConfigs kernel's ConfigState delivers to this
     *                      instance, pinned to its own tenant
     */
    public static List<String> seedMembers(String tenant, Map<String, Kernel.TenantConfigEntry> tenantConfigs) {
        if (tenantConfigs.isEmpty()) {
            log.warn("tenant {} has no TenantConfig: no Hazelcast seed members", tenant);
            return List.of();
        }
        if (tenantConfigs.size() > 1) {
            throw new IllegalStateException("tenant " + tenant + ": kernel delivered " + tenantConfigs.size()
                    + " TenantConfigs " + new TreeSet<>(tenantConfigs.keySet())
                    + ", not only its own tenant's: cannot tell whose seed members to join");
        }
        Map.Entry<String, Kernel.TenantConfigEntry> only = tenantConfigs.entrySet().iterator().next();
        List<String> members = only.getValue().getConfig().getStratum().getSeedMembersList().stream()
                .map(String::trim)
                .filter(m -> !m.isEmpty())
                .toList();
        log.info("tenant {} ({}): Hazelcast seed members {}", tenant, only.getKey(), members);
        return members;
    }

    /**
     * This tenant's TenantConfigs as kernel serves them to this instance: pinned to
     * its own tenant, projected to Stratum's slice. The generated watch may not have
     * delivered yet when the member starts, so an empty cache is backed by one read.
     */
    private Map<String, Kernel.TenantConfigEntry> tenantConfigs() {
        var configState = sm.getStateClients().services().configState();
        Map<String, Kernel.TenantConfigEntry> cached = configState.getTenantConfigsMap();
        if (!cached.isEmpty()) {
            return cached;
        }
        // trace: unrelated: the member's start reads its tenant's seeds once, whichever config delivery or call happens to start it
        return configState.fetchAllTenantConfigs();
    }

    /**
     * Places Hazelcast behind the generated member port (stratum#17): bound to
     * grpcconfig.member_port.target_address (loopback), reaching each other member
     * through a forward to its member port. The member port admits only a Stratum
     * member of this tenant, so another tenant's member never reaches Hazelcast.
     */
    private MemberNetwork memberNetwork(String tenant) {
        if (network != null) {
            return network;
        }
        var mp = sm.getConfig().getMemberPort();
        InetSocketAddress target = new InetSocketAddress(mp.getTargetAddress().getHost(), mp.getTargetAddress().getPort());
        List<String> seeds = seedMembers(tenant, tenantConfigs());
        int self = MemberNetwork.self(seeds, MemberNetwork.localHostname(), MemberNetwork::isLocalAddress);
        try {
            network = MemberNetwork.through(seeds, self, target, mp.getListenAddress().getPort(),
                    sm.getMemberPort()::forward);
        } catch (IOException e) {
            throw new UncheckedIOException("member port: cannot forward to the other members " + seeds, e);
        }
        return network;
    }

    /**
     * This instance's tenant, from the subject of its own service token (the
     * SPIFFE identity the fleet minted, /tenants/&lt;tid&gt;/services/stratum), never
     * from config: it names the only cluster this member may join.
     */
    private String tenant() {
        String subject;
        try {
            subject = TokenWrapper.parse(sm.getToken()).getSubject();
        } catch (Exception e) {
            throw new IllegalStateException("no service identity to take the tenant from: " + e.getMessage(), e);
        }
        return StratumMapConfig.tenantOf(subject);
    }

    /**
     * Applies a config: the first one brings the store up, a later one adjusts it.
     * {@code synchronized} because it is reachable from the lazy init, the config
     * deliveries and the setConfig RPC, on different threads, and two of them
     * bringing a member up at once would leave one joined to the cluster with
     * nobody holding it.
     */
    private synchronized void applyConfig(Stratum.Config cfg) {
        Duration ackTimeout = Duration.ofMillis(cfg.getWriteAckTimeoutMs());
        long hotWindowMs = hotWindowMs(cfg);
        long retentionMs = retentionMs(cfg);
        if (store != null) {
            store.setAckTimeout(ackTimeout);
            accounting.setWindows(hotWindowMs, retentionMs);
            this.config = cfg;
            log.info("config: write_ack_timeout_ms={}, accounting_hot_window_seconds={}, accounting_retention_hours={}"
                            + " (hazelcast_memory_mb={} applies at the next start)",
                    cfg.getWriteAckTimeoutMs(), cfg.getAccountingHotWindowSeconds(),
                    cfg.getAccountingRetentionHours(), cfg.getHazelcastMemoryMb());
            return;
        }
        log.info("config: hazelcast_memory_mb={}, write_ack_timeout_ms={}, accounting_hot_window_seconds={},"
                        + " accounting_retention_hours={}", cfg.getHazelcastMemoryMb(), cfg.getWriteAckTimeoutMs(),
                cfg.getAccountingHotWindowSeconds(), cfg.getAccountingRetentionHours());
        String tenant = tenant();
        HazelcastInstance hz = Hazelcast.newHazelcastInstance(StratumMapConfig.build(tenant,
                memberNetwork(tenant), StratumMapConfig.configuredBackupCount(), StratumMapConfig.configuredZone()));
        try {
            RecordStore s = new RecordStore(hz, new StratumRecordTypes(),
                    new GrpcRedoLog(sm.getGrpcClients().sys().redo()), ackTimeout);
            // Before the first replay, which rebuilds its index.
            AccountingTier tier = new AccountingTier(s, hotWindowMs, retentionMs);
            stores = new StratumStores(hz);
            accounting = tier;
            store = s;
            this.config = cfg;
            keeper = new Thread(() -> keepInSync(s), "stratum-replay");
            keeper.setDaemon(true);
            keeper.start();
            sweeper = new Thread(() -> sweep(tier), "stratum-accounting");
            sweeper.setDaemon(true);
            sweeper.start();
        } catch (RuntimeException e) {
            // Nothing holds the member: take it out of the cluster rather than leave
            // it owning partitions nobody can reach.
            hz.shutdown();
            throw e;
        }
    }

    /**
     * Replays whenever this member is the sequencer and out of sync with the
     * log, backing off while the redo is unreachable.
     */
    private static void keepInSync(RecordStore s) {
        long backoff = 1_000;
        while (!Thread.currentThread().isInterrupted()) {
            try {
                if (s.isSequencer() && !s.inSync()) {
                    // trace: unrelated: the keeper's replay is background work no request causes
                    s.catchUp();
                }
                backoff = 1_000;
                Thread.sleep(1_000);
            } catch (InterruptedException e) {
                return;
            } catch (RuntimeException e) {
                log.warn("replay from the redo service failed, retrying in {} ms: {}", backoff, e.getMessage());
                try {
                    Thread.sleep(backoff);
                } catch (InterruptedException ie) {
                    return;
                }
                backoff = Math.min(backoff * 2, MAX_REPLAY_BACKOFF_MS);
            }
        }
    }

    /** The hot window, in ms; the default when a config leaves it unset. */
    static long hotWindowMs(Stratum.Config cfg) {
        int s = cfg.getAccountingHotWindowSeconds() > 0 ? cfg.getAccountingHotWindowSeconds() : 3600;
        return s * 1_000L;
    }

    /** The retention, in ms; the default when a config leaves it unset. */
    static long retentionMs(Stratum.Config cfg) {
        int h = cfg.getAccountingRetentionHours() > 0 ? cfg.getAccountingRetentionHours() : 720;
        return h * 3_600_000L;
    }

    /**
     * Sweeps the accounting tier every tenth of its hot window (between 1 s and
     * a minute): hot records past the window into the index, and records past
     * their retention out of the store.
     */
    private void sweep(AccountingTier tier) {
        while (!Thread.currentThread().isInterrupted()) {
            try {
                Thread.sleep(Math.min(MAX_SWEEP_MS, Math.max(MIN_SWEEP_MS, hotWindowMs(config) / 10)));
                // trace: unrelated: the accounting sweep is background work no request causes
                tier.sweep();
            } catch (InterruptedException e) {
                return;
            } catch (RuntimeException e) {
                log.warn("accounting sweep failed, retrying at the next one: {}", e.getMessage());
            }
        }
    }

    @Override
    public void newTlsCert(X509.X509CertChain certChain, byte[] privateKeyDer) throws Exception {
        // mTLS for the redo client is handled by the generated ServiceManager.
    }

    @Override
    public synchronized void shutdown() {
        log.info("stratum shutting down");
        if (keeper != null) {
            keeper.interrupt();
        }
        if (sweeper != null) {
            sweeper.interrupt();
        }
        if (accounting != null) {
            accounting.shutdown();
        }
        RecordStore s = store;
        if (s != null) {
            s.shutdown();
            s.hazelcast().shutdown();
        }
    }

    // -----------------------------------------------------------------------
    // Pagination helpers
    // -----------------------------------------------------------------------

    static String i64Key(long value) {
        return String.format("%020d", Math.max(0L, value));
    }

    private static int compareKeys(List<String> left, List<String> right) {
        int n = Math.min(left.size(), right.size());
        for (int i = 0; i < n; i++) {
            int cmp = left.get(i).compareTo(right.get(i));
            if (cmp != 0) return cmp;
        }
        return Integer.compare(left.size(), right.size());
    }

    // Package-private: reused by the generated StratumRecordMaps (RecordMap.list<T>).
    static <T> CollectionRuntime.Page<T> pageSorted(
            List<T> all,
            CollectionRuntime.PageParams page,
            Function<T, List<String>> keyFor) throws ProtoException {
        // Rejected, not clamped: a limit no int can hold is a client that has asked
        // for something it cannot mean, and silently serving it a different page
        // hides that. Unchecked, the cast wraps negative and blows up inside
        // subList below as an INTERNAL, which tells the caller nothing.
        if (page.limit > Integer.MAX_VALUE) {
            throw new ProtoException(ProtoException.INVALID_ARGUMENT,
                    "page limit " + page.limit + " exceeds the maximum of " + Integer.MAX_VALUE);
        }
        all.sort((a, b) -> compareKeys(keyFor.apply(a), keyFor.apply(b)));
        int limit = (int) Math.max(1L, page.limit);
        int start = 0;
        if (page.after != null && page.after.keys != null) {
            while (start < all.size() && compareKeys(keyFor.apply(all.get(start)), page.after.keys) <= 0) {
                start++;
            }
        }
        // In long arithmetic: start + limit is an int overflow away from negative
        // for an in-range-but-huge limit, which subList reads as an end BEFORE its
        // start.
        int end = (int) Math.min((long) start + limit, all.size());
        List<T> items = new ArrayList<>(all.subList(start, end));
        CollectionRuntime.Cursor nextAfter = end < all.size() && !items.isEmpty()
                ? new CollectionRuntime.Cursor(keyFor.apply(items.get(items.size() - 1)))
                : null;
        return new CollectionRuntime.Page<>(items, nextAfter, all.size());
    }
}
