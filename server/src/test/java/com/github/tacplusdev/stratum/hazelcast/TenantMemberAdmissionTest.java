// Copyright (c) 2026 Jody Scott
// SPDX-License-Identifier: Apache-2.0
package com.github.tacplusdev.stratum.hazelcast;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.security.spec.ECGenParameterSpec;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509ExtendedTrustManager;
import javax.net.ssl.X509TrustManager;

import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.asn1.x509.BasicConstraints;
import org.bouncycastle.asn1.x509.Extension;
import org.bouncycastle.asn1.x509.GeneralName;
import org.bouncycastle.asn1.x509.GeneralNames;
import org.bouncycastle.cert.X509v3CertificateBuilder;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;

import com.google.protobuf.ByteString;

import io.grpc.CallOptions;
import io.grpc.ClientInterceptors;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;

import com.github.tacplusdev.stratum.StratumHandler;
import com.github.tacplusdev.stratum.model.chassis.jwk.ImmutableJwk;
import com.github.tacplusdev.stratum.model.chassis.key.ImmutableKey;
import com.github.tacplusdev.stratum.model.chassis.key.KeyHelpers;
import com.github.tacplusdev.stratum.model.chassis.memberport.MemberPort;
import com.github.tacplusdev.stratum.model.chassis.token.TokenWrapper;
import com.github.tacplusdev.stratum.model.types.generated.tenant_config.TenantConfigOuterClass.TenantConfig;
import com.github.tacplusdev.stratum.model.types.services.kernel.Kernel;
import com.github.tacplusdev.stratum.model.types.services.stratum.Stratum;
import com.github.tacplusdev.stratum.model.types.sys.jwk.JwkOuterClass;
import com.github.tacplusdev.stratum.model.types.sys.key.KeyOuterClass;
import com.github.tacplusdev.stratum.model.types.sys.memberport.Memberport;

/**
 * The acceptance test of stratum#17: two tenants' Stratum members on one network,
 * each Hazelcast bound to loopback behind the generated member port
 * (tacplus-dev/tacplus#212) and reaching the others only through
 * {@link MemberNetwork}. A fake kernel stands in for the fleet: one CA for every
 * serving certificate, one signing key for every token, as the real fleet has.
 *
 * <p>Tenant A's members form one cluster; tenant B's member, even seeded with A's
 * member port and given A's cluster name, never joins it; and a peer with no
 * token, another tenant's token, an expired token or no TLS at all reaches no
 * Hazelcast. Outbound, a member refuses a member port that presents another
 * tenant's certificate, or none, before it sends anything.
 */
class TenantMemberAdmissionTest {

    static final String TD = "td.example";
    static final String SVC = "stratum";
    static final String AUD = MemberPort.audienceFor(SVC);
    static final String A = "tenanta1";
    static final String B = "tenantb1";

    Fleet fleet;
    final List<AutoCloseable> closers = new ArrayList<>();

    @BeforeEach
    void setUp() throws Exception {
        fleet = new Fleet();
    }

    @AfterEach
    void tearDown() {
        for (int i = closers.size() - 1; i >= 0; i--) {
            try {
                closers.get(i).close();
            } catch (Exception ignored) {
                // Best effort.
            }
        }
    }

    /**
     * A's two members cluster through their member ports. B's member is seeded with
     * its own port and A's first member's port, and is given A's cluster name, so
     * the member port is all that keeps it out: it never joins, and A's data never
     * reaches it.
     */
    @Test
    void twoTenantsMembersNeverFormOneCluster() throws Exception {
        // Each tenant's members share a target port, as every pod of one Stratum
        // does; each member has its own loopback target IP, as each pod has its own
        // loopback. Two tenants' ports differ so their aliases can share this host.
        int portA = freePort();
        int portB = freePort();
        Member a1 = new Member(A, new InetSocketAddress("127.0.1.1", portA));
        Member a2 = new Member(A, new InetSocketAddress("127.0.1.2", portA));
        Member b1 = new Member(B, new InetSocketAddress("127.0.1.3", portB));

        List<String> seedsA = List.of(a1.seed(), a2.seed());
        a1.start(seedsA, 0, null);
        a2.start(seedsA, 1, null);
        waitFor("tenant A's members to form a cluster", 60_000, () -> a1.size() == 2 && a2.size() == 2);
        assertTrue(a1.minter.mints.get() > 0, "A's members talked through the member port");

        b1.start(List.of(b1.seed(), a1.seed()), 0, a1.hz.getConfig().getClusterName());
        Thread.sleep(8_000);
        assertEquals(1, b1.size(), "tenant B's member must not join tenant A's cluster");
        assertEquals(2, a1.size(), "tenant A's cluster is untouched");

        a1.hz.<String, String>getMap("probe").put("k", "from-a1");
        assertEquals("from-a1", a2.hz.<String, String>getMap("probe").get("k"), "A's members share data");
        assertNull(b1.hz.<String, String>getMap("probe").get("k"), "tenant B sees none of it");
    }

    /**
     * stratum#26: each tenant's members take their seeds from their own tenant's
     * StratumTenantConfig, the one entry of ConfigState.tenant_configs kernel's
     * tenant pin delivers to them, keyed by the tenant's namespace (stratum#50).
     * Each tenant forms its own cluster of exactly its own members, and neither
     * sees the other's data.
     */
    @Test
    void twoTenantsWithTheirOwnSeedMembersEachJoinOnlyTheirOwn() throws Exception {
        int portA = freePort();
        int portB = freePort();
        Member a1 = new Member(A, new InetSocketAddress("127.0.1.1", portA));
        Member a2 = new Member(A, new InetSocketAddress("127.0.1.2", portA));
        Member b1 = new Member(B, new InetSocketAddress("127.0.1.3", portB));
        Member b2 = new Member(B, new InetSocketAddress("127.0.1.4", portB));
        Map<String, Map<String, Kernel.TenantConfigEntry>> delivered = Map.of(
                A, Map.of("/tenants/a", tenantConfig("/tenants/a", a1.seed(), a2.seed())),
                B, Map.of("/tenants/b", tenantConfig("/tenants/b", b1.seed(), b2.seed())));

        List<Member> members = List.of(a1, a2, b1, b2);
        for (Member m : members) {
            List<String> seeds = StratumHandler.seedMembers(m.tenant, delivered.get(m.tenant));
            m.start(seeds, seeds.indexOf(m.seed()), null);
        }
        waitFor("each tenant's members to form its cluster", 60_000,
                () -> members.stream().allMatch(m -> m.size() == 2));
        assertEquals(StratumMapConfig.CLUSTER_NAME_PREFIX + A, a2.hz.getConfig().getClusterName());
        assertEquals(StratumMapConfig.CLUSTER_NAME_PREFIX + B, b2.hz.getConfig().getClusterName());
        for (Member m : members) {
            assertEquals(2, m.size(), m.tenant + "'s member joined exactly its own tenant's two members");
        }

        a1.hz.<String, String>getMap("probe").put("k", "from-a1");
        b1.hz.<String, String>getMap("probe").put("k", "from-b1");
        assertEquals("from-a1", a2.hz.<String, String>getMap("probe").get("k"), "A's members share A's data");
        assertEquals("from-b1", b2.hz.<String, String>getMap("probe").get("k"), "B's members share B's data");
    }

    /** The entry kernel keys {@code tenant} in ConfigState.tenant_configs, carrying Stratum's slice. */
    static Kernel.TenantConfigEntry tenantConfig(String tenant, String... seeds) {
        return Kernel.TenantConfigEntry.newBuilder()
                .setTenantName(tenant)
                .setConfig(TenantConfig.newBuilder()
                        .setStratum(Stratum.StratumTenantConfig.newBuilder().addAllSeedMembers(List.of(seeds))))
                .build();
    }

    /**
     * Inbound: a tunnel stream (memberport.MemberTunnel/Open) with no token,
     * another tenant's token or an expired token is refused at open, and a peer
     * speaking Hazelcast's own bytes in the clear is dropped: the member port
     * never even dials the target behind it.
     */
    @Test
    void aMemberWithNoTokenOrAnotherTenantsTokenIsRefused() throws Exception {
        try (CountingTarget target = new CountingTarget()) {
            MemberPort port = memberPort(A);
            InetSocketAddress listen = port.listen(loopback0(), target.address());
            ManagedChannel channel = tunnelClient(listen);
            closers.add(channel::shutdownNow);

            String[] tokens = {null, fleet.mint(B, 300), fleet.mint(A, -5)};
            for (String token : tokens) {
                Status.Code refused = open(channel, token).getCode();
                assertTrue(refused == Status.Code.UNAUTHENTICATED || refused == Status.Code.PERMISSION_DENIED,
                        "the member port admitted a stream it must refuse: " + refused);
            }
            try (Socket plain = new Socket()) {
                plain.connect(listen, 5_000);
                plain.getOutputStream().write("HZC".getBytes(StandardCharsets.US_ASCII));
                plain.getOutputStream().write(new byte[64]);
                assertTrue(dropped(plain, 15_000), "a plaintext member is dropped");
            }
            assertEquals(0, target.accepted.get(), "nothing may reach Hazelcast before a valid token");
        }
    }

    /**
     * Outbound: a member port that presents another tenant's certificate, or no
     * TLS at all, is refused in the handshake, so this member's token and bytes
     * never reach it.
     */
    @Test
    void aMemberPortPresentingAnotherTenantsCertificateOrNoneIsRefused() throws Exception {
        MemberPort port = memberPort(A);
        try (FakeMemberPort foreign = new FakeMemberPort(fleet.leaf(B), true);
                FakeMemberPort plaintext = new FakeMemberPort(null, false)) {
            for (FakeMemberPort remote : List.of(foreign, plaintext)) {
                InetSocketAddress local = port.forward(remote.address());
                try (Socket s = new Socket()) {
                    s.connect(local, 5_000);
                    s.getOutputStream().write("HZC".getBytes(StandardCharsets.US_ASCII));
                    s.getOutputStream().flush();
                    assertTrue(dropped(s, 15_000), "the tunnel to a refused member port stays open");
                } catch (IOException droppedWhileWriting) {
                    // Dropped before the write finished: as good.
                }
                waitFor("the remote to see the connection end", 15_000, () -> remote.ended.get() > 0);
                byte[] seen = remote.received.toByteArray();
                if (remote == foreign) {
                    assertEquals(0, seen.length, "a member sent bytes to a port it must refuse");
                } else {
                    // A plaintext peer sees the TLS ClientHello and nothing else.
                    assertEquals(0x16, seen[0], "a member spoke to a plaintext peer in the clear");
                }
                assertFalse(new String(seen, StandardCharsets.ISO_8859_1).contains("HZC"),
                        "Hazelcast's bytes reached a port the member must refuse");
            }
        }
    }

    // ---- Members ----

    /** One Stratum member: its member port, and its Hazelcast once started. */
    final class Member {
        final String tenant;
        final InetSocketAddress target;
        final Minter minter;
        final MemberPort port;
        final InetSocketAddress portAddress;
        HazelcastInstance hz;

        Member(String tenant, InetSocketAddress target) throws Exception {
            this.tenant = tenant;
            this.target = target;
            this.minter = new Minter(tenant);
            this.port = track(new MemberPort(SVC, TD, List.of(fleet.ca), minter, fleet.jwks::get,
                    fleet.leaf(tenant)::self));
            this.portAddress = port.listen(loopback0(), target);
        }

        /** This member's entry in a seed list: its member port. */
        String seed() {
            return portAddress.getHostString() + ":" + portAddress.getPort();
        }

        /**
         * Starts Hazelcast as StratumHandler does, this member at {@code self} in
         * {@code seeds}; {@code clusterName}, when set, overrides the tenant's own.
         */
        void start(List<String> seeds, int self, String clusterName) throws IOException {
            Config cfg = StratumMapConfig.build(tenant,
                    MemberNetwork.through(seeds, self, target, portAddress.getPort(), port::forward), 1, null);
            if (clusterName != null) {
                cfg.setClusterName(clusterName);
            }
            cfg.setProperty("hazelcast.logging.type", "slf4j");
            cfg.setProperty("hazelcast.max.join.seconds", "10");
            cfg.setProperty("hazelcast.wait.seconds.before.join", "1");
            cfg.getNetworkConfig().getJoin().getTcpIpConfig().setConnectionTimeoutSeconds(3);
            hz = Hazelcast.newHazelcastInstance(cfg);
            closers.add(hz::shutdown);
        }

        int size() {
            return hz.getCluster().getMembers().size();
        }
    }

    MemberPort memberPort(String tenant) throws Exception {
        return track(new MemberPort(SVC, TD, List.of(fleet.ca), new Minter(tenant), fleet.jwks::get,
                fleet.leaf(tenant)::self));
    }

    /** A member's token source, like the ServiceManager's: one token, renewed when half spent. */
    final class Minter implements MemberPort.TokenSource {
        final String tenant;
        final AtomicInteger mints = new AtomicInteger();
        private String cached;

        Minter(String tenant) {
            this.tenant = tenant;
        }

        @Override
        public synchronized String token() {
            if (cached == null || TokenWrapper.parse(cached).getExpiration() - System.currentTimeMillis() / 1000 < 150) {
                cached = fleet.mint(tenant, 300);
                mints.incrementAndGet();
            }
            return cached;
        }
    }

    // ---- The fake kernel ----

    /** The fleet's CA and the kernel's token signing key, with its JWKS. */
    static final class Fleet {
        final ImmutableKey kernel;
        final Map<String, ImmutableJwk> jwks = new ConcurrentHashMap<>();
        final KeyPair caKeys;
        final X509Certificate ca;
        final AtomicLong serial = new AtomicLong(100);

        Fleet() throws Exception {
            kernel = ImmutableKey.from(KeyHelpers.newEd25519Key());
            jwks.put(kernel.getProto().getId(), ImmutableJwk.from(jwkFor(kernel)));
            caKeys = ecKeys();
            X500Name name = new X500Name("CN=fleet-ca");
            X509v3CertificateBuilder b = new JcaX509v3CertificateBuilder(name, BigInteger.ONE,
                    new Date(System.currentTimeMillis() - 60_000), new Date(System.currentTimeMillis() + 86_400_000L),
                    name, caKeys.getPublic());
            b.addExtension(Extension.basicConstraints, true, new BasicConstraints(true));
            ca = new JcaX509CertificateConverter().getCertificate(
                    b.build(new JcaContentSignerBuilder("SHA256withECDSA").build(caKeys.getPrivate())));
        }

        /** A Stratum member token of {@code tenant}, for audience member:stratum. */
        String mint(String tenant, long ttlSeconds) {
            TokenWrapper tok = TokenWrapper.create()
                    .setIssuer("kernel")
                    .setAudience(AUD)
                    .setSubType("service")
                    .setSubject(SVC)
                    .setNamespace("/tenants/" + tenant)
                    .setExpiration(System.currentTimeMillis() / 1000 + ttlSeconds);
            tok.sign(kernel);
            return tok.getBase64();
        }

        /** {@code tenant}'s Stratum serving certificate, spiffe://td/tenants/&lt;tid&gt;/services/stratum. */
        Leaf leaf(String tenant) throws Exception {
            KeyPair keys = ecKeys();
            X509v3CertificateBuilder b = new JcaX509v3CertificateBuilder(new X500Name("CN=fleet-ca"),
                    BigInteger.valueOf(serial.incrementAndGet()),
                    new Date(System.currentTimeMillis() - 60_000), new Date(System.currentTimeMillis() + 86_400_000L),
                    new X500Name("CN=" + SVC), keys.getPublic());
            b.addExtension(Extension.subjectAlternativeName, false, new GeneralNames(new GeneralName(
                    GeneralName.uniformResourceIdentifier, "spiffe://" + TD + "/tenants/" + tenant + "/services/" + SVC)));
            X509Certificate cert = new JcaX509CertificateConverter().getCertificate(
                    b.build(new JcaContentSignerBuilder("SHA256withECDSA").build(caKeys.getPrivate())));
            return new Leaf(new MemberPort.Material(new X509Certificate[] {cert, ca}, keys.getPrivate()),
                    new X509Certificate[] {cert, ca}, keys);
        }
    }

    record Leaf(MemberPort.Material material, X509Certificate[] chain, KeyPair keys) {
        MemberPort.Material self() {
            return material;
        }
    }

    static KeyPair ecKeys() throws Exception {
        KeyPairGenerator g = KeyPairGenerator.getInstance("EC");
        g.initialize(new ECGenParameterSpec("secp256r1"));
        return g.generateKeyPair();
    }

    static JwkOuterClass.Jwk jwkFor(ImmutableKey key) {
        byte[] spki = key.getPublicKey().getEncoded();
        byte[] raw = new byte[32];
        System.arraycopy(spki, spki.length - 32, raw, 0, 32);
        return JwkOuterClass.Jwk.newBuilder()
                .setKid(key.getProto().getId())
                .setKty(KeyOuterClass.KeyType.KEY_TYPE_OKP)
                .setAlg(key.getAlg())
                .setCrv("Ed25519")
                .setX(Base64.getUrlEncoder().withoutPadding().encodeToString(raw))
                .build();
    }

    // ---- Peers that are not members ----

    /** A loopback listener standing in for Hazelcast: it counts the connections that reach it. */
    static final class CountingTarget implements AutoCloseable {
        final ServerSocket socket = new ServerSocket(0, 64, InetAddress.getLoopbackAddress());
        final AtomicInteger accepted = new AtomicInteger();

        CountingTarget() throws IOException {
            Thread t = new Thread(() -> {
                while (!socket.isClosed()) {
                    try (Socket ignored = socket.accept()) {
                        accepted.incrementAndGet();
                    } catch (IOException e) {
                        return;
                    }
                }
            }, "counting-target");
            t.setDaemon(true);
            t.start();
        }

        InetSocketAddress address() {
            return (InetSocketAddress) socket.getLocalSocketAddress();
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }

    /**
     * A remote "member port" that is not one: TLS with {@code leaf} (another
     * tenant's certificate) and gRPC's ALPN, or plain TCP when {@code tls} is
     * false. It records the application bytes it receives.
     */
    static final class FakeMemberPort implements AutoCloseable {
        final ServerSocket socket;
        final ByteArrayOutputStream received = new ByteArrayOutputStream();
        final AtomicInteger ended = new AtomicInteger();

        FakeMemberPort(Leaf leaf, boolean tls) throws Exception {
            if (tls) {
                KeyStore ks = KeyStore.getInstance("PKCS12");
                ks.load(null, null);
                ks.setKeyEntry("leaf", leaf.keys().getPrivate(), new char[0], leaf.chain());
                KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
                kmf.init(ks, new char[0]);
                SSLContext ctx = SSLContext.getInstance("TLSv1.3");
                ctx.init(kmf.getKeyManagers(), null, null);
                SSLServerSocket s = (SSLServerSocket) ctx.getServerSocketFactory().createServerSocket();
                SSLParameters p = s.getSSLParameters();
                p.setApplicationProtocols(new String[] {"h2"});
                s.setSSLParameters(p);
                socket = s;
            } else {
                socket = new ServerSocket();
            }
            socket.bind(loopback0());
            Thread t = new Thread(() -> {
                while (!socket.isClosed()) {
                    try (Socket in = socket.accept()) {
                        in.setSoTimeout(15_000);
                        InputStream is = in.getInputStream();
                        byte[] buf = new byte[4096];
                        int n;
                        while ((n = is.read(buf)) >= 0) {
                            synchronized (received) {
                                received.write(buf, 0, n);
                            }
                        }
                    } catch (IOException e) {
                        if (socket.isClosed()) {
                            return;
                        }
                    } finally {
                        ended.incrementAndGet();
                    }
                }
            }, "fake-member-port");
            t.setDaemon(true);
            t.start();
        }

        InetSocketAddress address() {
            return (InetSocketAddress) socket.getLocalSocketAddress();
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }

    // ---- Plumbing ----

    <T extends AutoCloseable> T track(T c) {
        closers.add(c);
        return c;
    }

    /**
     * A gRPC client of a member port's tunnel, over TLS, that trusts the fleet
     * CA. The member's certificate names it by SPIFFE ID, not by host, so the
     * chain is checked and the host is not, as a member's own client does.
     */
    ManagedChannel tunnelClient(InetSocketAddress addr) throws Exception {
        KeyStore ts = KeyStore.getInstance(KeyStore.getDefaultType());
        ts.load(null, null);
        ts.setCertificateEntry("ca", fleet.ca);
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(ts);
        X509TrustManager chain = (X509TrustManager) tmf.getTrustManagers()[0];
        X509ExtendedTrustManager fleetCa = new X509ExtendedTrustManager() {
            @Override
            public void checkServerTrusted(X509Certificate[] c, String authType) throws CertificateException {
                chain.checkServerTrusted(c, authType);
            }

            @Override
            public void checkServerTrusted(X509Certificate[] c, String authType, Socket s) throws CertificateException {
                chain.checkServerTrusted(c, authType);
            }

            @Override
            public void checkServerTrusted(X509Certificate[] c, String authType, SSLEngine e) throws CertificateException {
                chain.checkServerTrusted(c, authType);
            }

            @Override
            public void checkClientTrusted(X509Certificate[] c, String authType) throws CertificateException {
                throw new CertificateException("a client only");
            }

            @Override
            public void checkClientTrusted(X509Certificate[] c, String authType, Socket s) throws CertificateException {
                throw new CertificateException("a client only");
            }

            @Override
            public void checkClientTrusted(X509Certificate[] c, String authType, SSLEngine e) throws CertificateException {
                throw new CertificateException("a client only");
            }

            @Override
            public X509Certificate[] getAcceptedIssuers() {
                return new X509Certificate[] {fleet.ca};
            }
        };
        return NettyChannelBuilder.forAddress(addr)
                .sslContext(GrpcSslContexts.forClient().trustManager(fleetCa).build())
                .build();
    }

    /**
     * Opens one tunnel stream with {@code token} (none when null), sends
     * Hazelcast's first bytes, and returns the status the stream ends with.
     */
    static Status open(ManagedChannel channel, String token) throws Exception {
        Metadata headers = new Metadata();
        if (token != null) {
            headers.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER), "Bearer " + token);
        }
        CompletableFuture<Status> ended = new CompletableFuture<>();
        StreamObserver<Memberport.MemberChunk> out = ClientCalls.asyncBidiStreamingCall(
                ClientInterceptors.intercept(channel, MetadataUtils.newAttachHeadersInterceptor(headers))
                        .newCall(MemberPort.OPEN_METHOD, CallOptions.DEFAULT),
                new StreamObserver<Memberport.MemberChunk>() {
                    @Override
                    public void onNext(Memberport.MemberChunk chunk) {
                        // A refused stream carries nothing back.
                    }

                    @Override
                    public void onError(Throwable t) {
                        ended.complete(Status.fromThrowable(t));
                    }

                    @Override
                    public void onCompleted() {
                        ended.complete(Status.OK);
                    }
                });
        out.onNext(Memberport.MemberChunk.newBuilder()
                .setSessionId("probe")
                .setPayload(ByteString.copyFrom("HZC", StandardCharsets.US_ASCII))
                .build());
        return ended.get(15, TimeUnit.SECONDS);
    }

    /** True once the peer ends the connection within {@code timeoutMillis}. */
    static boolean dropped(Socket s, long timeoutMillis) throws IOException {
        s.setSoTimeout((int) timeoutMillis);
        InputStream in = s.getInputStream();
        byte[] buf = new byte[4096];
        try {
            while (in.read(buf) >= 0) {
                // Drain whatever arrived before the drop.
            }
            return true;
        } catch (SocketTimeoutException e) {
            return false;
        } catch (IOException e) {
            return true;
        }
    }

    static void waitFor(String what, long timeoutMillis, BooleanSupplier cond) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMillis;
        while (!cond.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("timed out waiting for " + what);
            }
            Thread.sleep(50);
        }
    }

    static InetSocketAddress loopback0() {
        return new InetSocketAddress(InetAddress.getLoopbackAddress(), 0);
    }

    static int freePort() throws IOException {
        try (ServerSocket s = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            return s.getLocalPort();
        }
    }
}
