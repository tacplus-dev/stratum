// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.grpc.stub.StreamObserver;

import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;

import com.github.tacplusdev.stratum.hazelcast.MemberNetwork;
import com.github.tacplusdev.stratum.hazelcast.StratumMapConfig;
import com.github.tacplusdev.stratum.store.MemberJournal;
import com.github.tacplusdev.stratum.store.RecordStore;
import com.github.tacplusdev.stratum.store.ReplicatedJournal;
import com.github.tacplusdev.stratum.store.TenantSliceWriter;
import com.github.tacplusdev.stratum.model.s2sm.internal.grpc.servers.services.stratum.SliceWriter.SliceWriterHandler;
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
 * <p>The store is built once, on the first config: this member's journal on
 * its own volume ({@code local_journal}, required: stratum#87), bound to this
 * instance's tenant, the Hazelcast member, the record store over the tenant's
 * replicated journal (every member journals every logged write; a write is acked
 * once {@code local_journal.min_durable_copies} members hold it), and a keeper
 * thread that starts a reign whenever this member is the sequencer and out of
 * sync: at start, after any membership change, and after a failed write. Until
 * the first reign finishes the plane answers UNAVAILABLE. Its own thread purges
 * soft deletions past their grace once a minute ({@link RecordStore#purgeExpired}),
 * off the keeper, so a long sweep never delays a readiness report. Every row stays
 * resident in memory and every read is served from there; the journal is for
 * durability and recovery only.
 *
 * <p>Readiness (stratum#102): the keeper also reports grpc.health.v1 service
 * {@value #REIGN_HEALTH_SERVICE}, SERVING only while this member's journal holds
 * the baseline of the reign the sequencer last completed and every line since
 * ({@link ReplicatedJournal#ready}), through the generated ServiceManager's
 * shared health manager, which the kubelet's probe port reads. {@code ""} keeps
 * its meaning (the handler has started), so a startup probe does not wait for a
 * reign. Until the first report the name answers NOT_FOUND, which the kubelet
 * also treats as not ready.
 *
 * <p>The generated ServiceManager delivers the validated config before it
 * builds any server, and a failed delivery aborts the start, so the plane's
 * lazy init ({@link #recordStore}) only runs after a failed start, and it
 * refuses too: the default config names no journal.
 *
 * <p>A later config never rebuilds the store: its rows are memory, and tearing
 * the member down would turn a config change into a replay. The ack timeout
 * applies at once; hazelcast_memory_mb and local_journal at the next start.
 *
 * <p>The members to join are not in that Config, which is the same for every
 * tenant: they are this tenant's own StratumTenantConfig.seed_members, read from
 * kernel's ConfigState.tenant_configs when the member starts (stratum#26).
 */
public class StratumHandler extends StratumVServiceBase {

    private static final Logger log = LoggerFactory.getLogger(StratumHandler.class);

    /** The longest the keeper waits between replay attempts while the journal cannot be replayed. */
    private static final long MAX_REPLAY_BACKOFF_MS = 30_000;
    /** How often this member purges soft deletions past their grace, when it is the sequencer (stratum#89). */
    private static final Duration PURGE_INTERVAL = Duration.ofMinutes(1);
    /** The grpc.health.v1 service a member's readiness probe asks: SERVING while it is in sync with a completed reign. */
    public static final String REIGN_HEALTH_SERVICE = "stratum.Reign";

    private final ServiceManager sm;
    private volatile Stratum.Config config;
    // volatile: the record plane reads these from gRPC threads on every call.
    private volatile RecordStore store;
    private volatile StratumStores stores;
    // The forwards to the other members' ports, opened once: a retried start reuses them.
    private MemberNetwork network;
    private Thread keeper;
    private ScheduledExecutorService purger;
    private MemberJournal memberJournal;
    private ReplicatedJournal journal;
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
        recordStore();
        if (recordMaps == null) {
            // Suppliers, not captured references, so the plane sees the store once
            // it is up. The query registry is a Hazelcast map: a handle opened on one
            // member is served by whichever member the client fails over to.
            recordMaps = new StratumRecordMaps(() -> stores, () -> store,
                    () -> store.hazelcast().getMap(StratumMapConfig.RECORD_QUERIES_MAP));
        }
        return recordMaps;
    }

    private synchronized RecordStore recordStore() {
        if (store == null) {
            applyConfig(Helpers.configDefaults(Stratum.Config.getDefaultInstance()).build());
        }
        return store;
    }

    @Override
    public SliceWriterHandler getSliceWriterGrpcImpl() {
        return new TenantSliceWriter(this::recordStore);
    }

    @Override
    public void handleSliceWriterConfig(Stratum.Config cfg) throws Exception {
        applyConfig(cfg);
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
                // The wrapper refuses SetConfig on deployment-config roots before dispatch (tacplus#1261).
                // Refuse here too if the wrapper changes (stratum#84). Only bootstrap/config deliveries
                // such as handleConfig supply deployment config.
                throw new ProtoException(ProtoException.PERMISSION_DENIED,
                        "SetConfig: the root holds fleet deployment config, written only in-process by pipeline apply"
                                + " or boot install, never over the network");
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

    /** {@code cfg}'s journal directory: local_journal is required, and its disk_dir absolute. */
    static Path journalDir(Stratum.Config cfg) {
        if (!cfg.hasLocalJournal()) {
            throw new IllegalStateException("local_journal is required: Stratum persists its tenant only to a journal"
                    + " on each member's own volume");
        }
        String dir = cfg.getLocalJournal().getDiskDir();
        if (dir.isEmpty() || !Path.of(dir).isAbsolute()) {
            throw new IllegalStateException("local_journal.disk_dir must be an absolute directory, not \"" + dir + "\"");
        }
        return Path.of(dir);
    }

    /**
     * Opens this member's journal in {@code cfg.local_journal.disk_dir}, bound
     * to {@code tenant} (stratum#87). Without local_journal there is nowhere to
     * persist, so the store refuses to start; there is no redo service.
     */
    public static MemberJournal openJournal(Stratum.Config cfg, String tenant) {
        Path dir = journalDir(cfg);
        try {
            return MemberJournal.open(dir, tenant, cfg.getLocalJournal().getMaxLineBytes());
        } catch (IOException e) {
            throw new UncheckedIOException("local_journal.disk_dir " + dir + ": cannot open this member's journal: "
                    + e.getMessage(), e);
        }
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
     * {@code synchronized} because it is reachable from the lazy init and the
     * config deliveries on different threads, and two of them
     * bringing a member up at once would leave one joined to the cluster with
     * nobody holding it.
     */
    private synchronized void applyConfig(Stratum.Config cfg) {
        Duration ackTimeout = Duration.ofMillis(cfg.getWriteAckTimeoutMs());
        if (store != null) {
            store.setAckTimeout(ackTimeout);
            journal.setTimeout(ackTimeout);
            this.config = cfg;
            log.info("config: write_ack_timeout_ms={} (hazelcast_memory_mb={} and local_journal apply at the next start)",
                    cfg.getWriteAckTimeoutMs(), cfg.getHazelcastMemoryMb());
            return;
        }
        log.info("config: hazelcast_memory_mb={}, write_ack_timeout_ms={}, local_journal.disk_dir={},"
                        + " min_durable_copies={}", cfg.getHazelcastMemoryMb(), cfg.getWriteAckTimeoutMs(),
                cfg.getLocalJournal().getDiskDir(), cfg.getLocalJournal().getMinDurableCopies());
        journalDir(cfg);
        String tenant = tenant();
        MemberNetwork net = memberNetwork(tenant);
        // The tenant's members are its seed members; W of them must hold each write.
        int members = net.peers().size() + 1;
        ReplicatedJournal.requireSupported(members, cfg.getLocalJournal().getMinDurableCopies());
        // First, before the member joins: a missing, locked or foreign journal refuses the start.
        MemberJournal own = openJournal(cfg, tenant);
        HazelcastInstance hz = null;
        try {
            var hzConfig = StratumMapConfig.build(tenant, net, StratumMapConfig.configuredBackupCount(),
                    StratumMapConfig.configuredZone());
            // The other members' journal calls reach this member's journal through it.
            hzConfig.getUserContext().put(ReplicatedJournal.USER_CONTEXT_KEY, own);
            hz = Hazelcast.newHazelcastInstance(hzConfig);
            ReplicatedJournal replicated = new ReplicatedJournal(hz, own, members,
                    cfg.getLocalJournal().getMinDurableCopies(), ackTimeout);
            RecordStore s = new RecordStore(hz, new StratumRecordTypes(), replicated, ackTimeout,
                    Duration.ofMillis(cfg.getStoreClockMaxForwardMs()), cfg.getStoreClockCatchUpPercent());
            stores = new StratumStores(hz);
            memberJournal = own;
            journal = replicated;
            store = s;
            this.config = cfg;
            keeper = new Thread(() -> keepInSync(s, new ReignReadiness(replicated::ready,
                    serving -> sm.setServiceServing(REIGN_HEALTH_SERVICE, serving))), "stratum-replay");
            keeper.setDaemon(true);
            keeper.start();
            purger = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "stratum-purge");
                t.setDaemon(true);
                return t;
            });
            purger.scheduleWithFixedDelay(() -> purge(s), PURGE_INTERVAL.toMillis(), PURGE_INTERVAL.toMillis(),
                    TimeUnit.MILLISECONDS);
        } catch (RuntimeException | Error e) {
            // Nothing holds the member: take it out of the cluster rather than leave
            // it owning partitions nobody can reach, and release the volume.
            if (hz != null) {
                try {
                    hz.shutdown();
                } catch (RuntimeException cleanup) {
                    e.addSuppressed(cleanup);
                }
            }
            try {
                own.close();
            } catch (RuntimeException cleanup) {
                e.addSuppressed(cleanup);
            }
            throw e;
        }
    }

    /**
     * Replays whenever this member is the sequencer and out of sync with the
     * journal, backing off while the journal cannot be replayed, and reports
     * this member's readiness after every attempt and every second.
     */
    private static void keepInSync(RecordStore s, ReignReadiness readiness) {
        long backoff = 1_000;
        while (!Thread.currentThread().isInterrupted()) {
            try {
                readiness.report();
                if (s.isSequencer() && !s.inSync()) {
                    // trace: unrelated: the keeper's replay is background work no request causes
                    s.catchUp();
                    readiness.report();
                }
                backoff = 1_000;
                Thread.sleep(1_000);
            } catch (InterruptedException e) {
                return;
            } catch (RuntimeException e) {
                readiness.report();
                log.warn("replay from the journal failed, retrying in {} ms: {}", backoff, e.getMessage());
                try {
                    Thread.sleep(backoff);
                } catch (InterruptedException ie) {
                    return;
                }
                backoff = Math.min(backoff * 2, MAX_REPLAY_BACKOFF_MS);
            }
        }
    }

    /**
     * One purge sweep; it never throws, so the schedule keeps running. A purge that is not acked leaves the
     * store out of sync, and the keeper replays, which decides it.
     */
    private static void purge(RecordStore s) {
        try {
            int purged = s.purgeExpired();
            if (purged > 0) {
                log.info("purged {} soft deletion(s) past their grace", purged);
            }
        } catch (RuntimeException e) {
            log.warn("purging soft deletions past their grace failed; the next sweep retries: {}", e.getMessage());
        }
    }

    /** Sets {@value #REIGN_HEALTH_SERVICE} on the ServiceManager's health manager when the journal's readiness changes. */
    static final class ReignReadiness {
        private final BooleanSupplier ready;
        private final Consumer<Boolean> publish;
        private Boolean reported;

        ReignReadiness(BooleanSupplier ready, Consumer<Boolean> publish) {
            this.ready = ready;
            this.publish = publish;
        }

        /** Publishes a change; never throws, so the keeper that calls it keeps reigning. */
        void report() {
            boolean now;
            try {
                now = ready.getAsBoolean();
            } catch (RuntimeException e) {
                log.warn("{}: readiness unknown, reported not ready: {}", REIGN_HEALTH_SERVICE, e.getMessage());
                now = false;
            }
            if (reported == null || reported != now) {
                try {
                    publish.accept(now);
                    log.info("{} is {}", REIGN_HEALTH_SERVICE, now ? "SERVING" : "NOT_SERVING");
                    reported = now;
                } catch (RuntimeException e) {
                    log.warn("{}: could not report {}; retrying: {}", REIGN_HEALTH_SERVICE,
                            now ? "SERVING" : "NOT_SERVING", e.getMessage());
                }
            }
        }
    }

    @Override
    public void newTlsCert(X509.X509CertChain certChain, byte[] privateKeyDer) throws Exception {
        // Nothing to do: Stratum calls no other service itself, and the generated
        // ServiceManager installs the certificate where it is used.
    }

    @Override
    public synchronized void shutdown() {
        log.info("stratum shutting down");
        if (keeper != null) {
            keeper.interrupt();
        }
        if (purger != null) {
            // Not shutdownNow: a sweep's append and ack wait are not interrupted. It ends with the store below.
            purger.shutdown();
        }
        RecordStore s = store;
        if (s != null) {
            s.shutdown();
            s.hazelcast().shutdown();
        }
        if (memberJournal != null) {
            memberJournal.close();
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
