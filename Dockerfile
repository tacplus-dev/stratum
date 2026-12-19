# Stratum — Release Image
# Distroless Java 21 base with no shell.
# The launcher (tacplus-dev/launcher) reads LAUNCH_CMD and supervises the java
# process. It comes from a pinned tacplus-dev/launcher release, its sha256 from
# that release's checksums.txt: the build fails on any other binary. To move it,
# change the version and both checksums together.

# Stratum's durable state is its tenant's journal, on a persistent volume the
# operator mounts at Config.local_journal.disk_dir (docs/DURABILITY.md). The
# image declares no volume and has no such directory: a pod without the mount
# refuses to start rather than journal to its own filesystem.

ARG LAUNCHER_VERSION=v0.1.1
ARG LAUNCHER_SHA256_amd64=f1c6685461b798eb5fc438e87db1012afccef77256d40bd8879078881a6c1a88
ARG LAUNCHER_SHA256_arm64=34a6a263673fd53f7c55a0520068b0f218a6b8c35bcb6d18fa949808e01c3119

# Both binaries are fetched and checked in one stage, and the final stage copies
# its platform's: a FROM naming the stage by ${TARGETARCH} reads to trivy as an
# untagged image (DS-0001, #40).
FROM scratch AS launcher
ARG LAUNCHER_VERSION
ARG LAUNCHER_SHA256_amd64
ARG LAUNCHER_SHA256_arm64
ADD --chmod=0755 --checksum=sha256:${LAUNCHER_SHA256_amd64} \
    https://github.com/tacplus-dev/launcher/releases/download/${LAUNCHER_VERSION}/launcher-linux-amd64 /launcher-amd64
ADD --chmod=0755 --checksum=sha256:${LAUNCHER_SHA256_arm64} \
    https://github.com/tacplus-dev/launcher/releases/download/${LAUNCHER_VERSION}/launcher-linux-arm64 /launcher-arm64

# The base is pinned by digest, so the image main builds is the image main
# names: move the digest in a commit of its own when distroless publishes
# fixes (#40). Its unfixed MEDIUM, LOW and UNKNOWN advisories are recorded in
# security-baseline.json under this digest: a commit that moves the digest
# moves them too (`looper-scan baseline`), or the next nightly reports them new.
# Moved 2026-12-10 to the build carrying glibc 2.41-12+deb13u6 (CVE-2026-136270).
FROM gcr.io/distroless/java21-debian13@sha256:29750d2a367acdc928604e0e188e7ca8025ee29b0e6d19eae15a72e4e43dc8fe

ARG BUILD_DATE
ARG VCS_REF
ARG VERSION

LABEL org.opencontainers.image.created="${BUILD_DATE}" \
      org.opencontainers.image.authors="Jody Scott" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${VCS_REF}" \
      org.opencontainers.image.vendor="tacplus-dev" \
      org.opencontainers.image.title="stratum" \
      org.opencontainers.image.description="Per-tenant, in-memory record store (Hazelcast); durability through a journal on the tenant's volume"

COPY server/target/stratum.jar /app/stratum.jar

ARG TARGETARCH
COPY --from=launcher /launcher-${TARGETARCH} /usr/local/bin/launcher

USER nonroot

# Extra JVM flags can be appended via JAVA_TOOL_OPTIONS (automatically read by the JVM).
ENV LAUNCH_CMD="java -XX:+UseG1GC -XX:MaxGCPauseMillis=200 -XX:+UseContainerSupport -XX:MaxRAMPercentage=75.0 -XX:MinRAMPercentage=50.0 -XX:+ExitOnOutOfMemoryError -XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath=/tmp/stratum-heapdump.hprof -Djava.net.preferIPv4Stack=true -Dio.netty.recycler.maxCapacityPerThread=0 -jar /app/stratum.jar"
# The launcher probes gRPC health in plaintext without HEALTH_CA, so it watches
# the chassis's plaintext health_probe_port, not the TLS port (tacplus-dev/launcher#7).
ENV HEALTH_PORT=8444

ENTRYPOINT ["launcher"]
