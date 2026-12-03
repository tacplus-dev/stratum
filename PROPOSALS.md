# Proposals: stratum

Written by loopers. Each proposal: what, why, links. Jody promotes accepted ones into ROADMAP.md (via an agent);
the looper then marks it `promoted` or `declined` here with the date.

## Open
- **<title>** (<date>, <issue/run link>): <what and why>
- **tacplus Java chassis: Javalin 7, or no Javalin** (2026-10-27, #11): stratum now pins Javalin 7.2.4
  (Jetty 12.1.14) over the 6.7.0 that tacplus's dependency list carries, because Javalin 6 brings Jetty 11
  (end of community support, two HIGH advisories, fixes only on 12). Stratum's generated chassis only names
  the type: `GrpcServer.httpServer` is never assigned (only `stop()` on null) and
  `ServiceImplementation.registerRESTEndpoints(Javalin, String)` is never called, so it compiles against 7
  unchanged. tacplus should move the Java chassis to Javalin 7 for every Java service, or drop the unused
  Javalin from it (and the Jetty/Kotlin stack it puts in each image). Needs a tacplus issue.
- **A dependency audit in `just gates`** (2026-10-27, #13): the gates are generation, the tracked-output
  check, the build and the tests. #11, #12 and the Hazelcast/Bouncy Castle/jackson bumps were all found by
  the nightly scan, not on the change that would have let them in. An audit step (OWASP dependency-check
  or `osv-scanner` over the resolved tree, failing on HIGH and above) would catch them before the push;
  #13's triage did not decide it, so it needs its own issue and a decision on the threshold.
- **An image smoke test** (2026-10-27, #14): no gate builds the release image. #14 moved the base to
  `java21-debian13` and was checked by hand: `docker build` with the real jar and launcher, then the
  container started the same on debian12 and debian13 (gRPC health on the plaintext probe port 8444 answers
  `NOT_SERVING`, 8443 is not up without a kernel state-store endpoint in the bootstrap config). A recipe that
  builds the image and starts it against a stub state store until 8443 answers `SERVING` would turn that
  into a check, and would cover the next base or JDK move (java25-debian13 is published). Since #16 the
  image takes the launcher from tacplus-dev/launcher v0.1.0 (`ADD --checksum`), on `HEALTH_PORT=8444`; that
  was checked only through BuildKit's Dockerfile frontend (the LLB fetches each arch's pinned URL with its
  sha256) and by running the released binary outside an image, so the same smoke test would also cover the
  launcher pin, its health probe and its next move.
  into a check, and would cover the next base or JDK move (java25-debian13 is published).
- **amd64 release images, and a smoke test of the published one** (2026-11-13, #3): the release workflow
  builds linux/arm64 only (`PLATFORMS` in `.github/workflows/release.yml`), amd64 off by default like the
  fleets' `images/pins.yaml`; turning it on is the one-line change there. No step starts the published image:
  the image smoke test above, run on the image the workflow pushes, would check it before the GitHub release.
- **Release v0.1.x from `release/0.1` with the workflow** (2026-11-13, #3): `release/0.1` predates
  `release.yml`, so a tag there does not run it; it is published by the `publish` dispatch from main (README
  Releasing). Backporting `release.yml` and `ci/` to `release/0.1` would let its tags release themselves.
- **One SLF4J provider in the jar** (2026-10-27, #14): the server pulls in both logback and `slf4j-simple`
  (root `pom.xml` dependencyManagement, `model/pom.xml`, `server/pom.xml`), so every start prints
  `Class path contains multiple SLF4J providers`. Logback wins today, but the choice is classpath order. If
  `slf4j-simple` is only there for tacplus's generated model, it should be test scope or excluded; check
  what tacplus's dependency list expects first.
- **The operator renders the per-tenant Stratum** (2026-10-28, #2): stratum.proto now declares
  `tenant_owned: true` and holds no durable state. The operator (tacplus-dev/operator) has to run one
  Stratum per tenant with no volume, deliver that tenant's members as its `StratumTenantConfig.seed_members` slice of the TenantConfig kernel holds (#26, operator#2 option B; was `Config.seed_members`, #23; required since #18: a member without seeds refuses to start, and there is no multicast fallback; a one-member tenant names itself), set
  `STRATUM_ZONE` from the node's `topology.kubernetes.io/zone` (zone-aware backups), and size memory for
  the tenant's whole dataset (nothing is evicted). The member count per tenant is the footprint knob; one
  is allowed. Since #17 it also renders `grpcconfig.member_port` (`listen_address` the pod's member port,
  5001, the only Hazelcast port the pod exposes; `target_address` a loopback address outside `127.0.2.0/24`,
  the same port on every member), lists `seed_members` as every member's member port, its own included,
  in the same order on every member (a member's place in it is its loopback alias), and the NetworkPolicy
  on the member port (operator#2) as a second layer. Needs an operator issue.
- **Purge soft-deleted rows again** (2026-10-28, #2): the daily checkpoint purged rows whose
  `(spec.deleted_flag)` was set after `deleted_max_age_seconds`; it went with the disk path, and nothing
  purges them now (docs/DURABILITY.md, Known gaps). A sweep on the sequencer that issues `Delete`
  through the write path (so the redo logs it) would restore it; it needs a delete timestamp, which
  `(spec.store_epoch)` gave.
- **Drop google-cloud-storage** (2026-10-28, #2): `proto/dependencies.yaml` pins it only so tacplus
  emits `GcsArchiveSink` for the hot redo archive, which #2 removed. Dropping it (and the jackson-bom
  and opentelemetry-bom pins it needs, #8 and #19) removes a dependency tree with a history of HIGH
  advisories. Check that nothing in the generated model still needs it first.
- **Split brain** (2026-10-28, #2): the redo's strict seq keeps the log single-writer, so a split
  cannot fork the database; but a minority side keeps answering reads from what it holds. Hazelcast
  split-brain protection on reads (or refusing reads without the sequencer) would close that.
- **tacplus#205: a depends cycle merges the project's published proto** (2026-10-28, #2): letsencrypt
  depends on stratum, so stratum cannot generate a proto change before it is on `main`. #2 was verified
  with an explicit `--src` merge and the gates re-run after the push.
- **E2E tests through the instance's tenant door** (2026-10-30, #20): `TenantQueryScopeE2ETest` and
  `RecordWriteSurfaceE2ETest` stub `Authorizer.authorize` whole to skip the token signature check, so the door that
  refuses another tenant's caller on a tenant-owned instance (`setHostNamespace`, tacplus#207) is never exercised over
  the wire here; only the route check and the handle check behind it are. Signing the test tokens with a test JWK
  source instead would put the shipped `authorize` on the path.
- **`STRATUM_BACKUP_COUNT` and `STRATUM_ZONE` out of env too** (2026-11-01, #23): #23 moved the seed
  members into `Config.seed_members` (and #26 on into the tenant's `StratumTenantConfig` slice); stratum still reads these two from env
  (`StratumMapConfig.configuredBackupCount`, `configuredZone`). Under the uni-config's interim rule
  (tacplus-dev/operator#17: no env but downward-API pod identity) both have to go: `backup_count` fits
  `Config`, or the `StratumTenantConfig` slice if it is to differ per tenant (#26); the zone is per-node, so it is either node identity (allowed with `NODE_NAME`, if stratum
  looks the zone up itself) or a downward-API value Jody has to add to the allowlist. Also: the operator
  still renders `STRATUM_WS_SEED_MEMBERS` and `STRATUM_MEMBER_ROLE`, which nothing has read since #2;
  operator#17 can drop them now, and `STRATUM_SEED_MEMBERS` once it renders `seed_members`.
- **A gate on the plugins' own classpath** (2026-11-02, #25): the OSV check covers the project's resolved tree,
  not the realms Maven runs plugins in, so maven-shade-plugin on plexus-utils 3.5.1 (GHSA-6fmv-xxpf-w3cw) was
  found by hand, and nothing here would catch the root pom's override being dropped while shade still asks
  for an affected plexus-utils. A check reading the `Populating class realm plugin>...` blocks of
  `mvn -X package`, like fleet-dev's `checks/shade.sh` (tacplus-dev/fleet-dev#17), or scanning those realms'
  jars, would; it costs another package build per gates run unless it reads the gates' own build log.
  #30 added antrun's override (plexus-utils 4.0.3) and moved exec and build-helper to clean releases, found
  the same way (tacplus-dev/fleet-dev#18, whose `checks/plugins.sh` is the model for those three realms).
  exec-maven-plugin has no execution in the gates' build, so its realm only shows up under a goal run
  directly (`mvn -X -pl model exec:help`).
  The 2026-11-06 nightly scan found six more realms the same way (#31): compiler, jar, resources, plugin-plugin,
  protobuf-maven-plugin and the os-maven-plugin build extension (plexus-utils, commons-io, aircompressor, guava,
  jsoup). An OSV query of every `Included:` jar in `mvn -X package` (17 realms, 127 jars) found them in one pass,
  so the check could read the gates' own build log rather than keep a per-plugin list.
  #31 fixed them (compiler 3.16.0, jar 3.5.1, plugin-plugin 3.16.0; plexus-utils 3.6.1 overrides on resources
  3.5.0, protobuf-maven-plugin 0.6.1 and os-maven-plugin 1.7.1, now declared as a plugin with
  `<extensions>true</extensions>` so it can take them, plus commons-lang3 3.20.0 on os-maven-plugin): every
  realm's jars (106, 20 realms) are clean on OSV. fleet-dev's docs/java-plugins.md has no entry for compiler, resources,
  protobuf-maven-plugin or os-maven-plugin, and covers jar 3.5.0 and plugin-plugin 3.15.1 with plexus-archiver
  overrides where 3.5.1 and 3.16.0 now need none: a fleet-dev issue, as tacplus-dev/fleet-dev#17/#18 were.
  #42 pinned clean 3.5.0 (plexus-utils 4.0.3 override) and deploy 3.2.0, whose defaults (clean 3.2.0 on
  commons-io 2.6, deploy 3.1.4 on plexus-utils 4.0.1) no recipe runs: a check reading only the gates' build log
  would never see those realms, so it needs `mvn -X clean deploy -DaltDeploymentRepository=scratch::file://...`
  (or `help:effective-pom`'s plugin versions checked against fleet-dev's `dependencies.yaml`) to cover them.
- **model's antrun step and `just generate` run different compilers** (2026-11-03, #30): `just generate`
  runs `tacplus build --tag latest`, while model's antrun target runs plain `tacplus build` when the
  generated sources are missing (a bare `mvn install`). Running that target produced different sources
  from the gates' (eventbus and kernel gRPC stubs, `annotations/` missing), so a bare `mvn install` from
  a clean checkout does not build what the gates build. Passing `--tag latest` there too, or failing
  with "run just generate", would close the gap.
- **Audit the release jar, and publish the result** (2026-11-03, nightly scan, #28): an OSV check of the
  resolved pom tree came back clean (164 packages, every scope), while `trivy rootfs` over `server/target/stratum.jar`
  found jackson 2.21.2 and 3.1.2 with HIGH advisories shaded inside Hazelcast 5.7.0 (`com.hazelcast.shaded.*`),
  which no tree can show. #28 put the jar scan in the gates (`just audit-jar`); the image (with the image smoke
  test) is still not scanned. And CI runs only `planning-files`, so there is no security report for the
  nightly scan to read: the README has no "Security checks" section and code scanning has no analysis. A workflow
  that runs that audit on push and uploads SARIF (or a README section that says where the report lives) would
  give the scan one to read.
- **Bump Hazelcast when it re-shades a fixed jackson** (2026-11-03, #28): the eight jackson advisories shaded in
  Hazelcast 5.7.0 are accepted as unreachable until 2026-12-03 (`security-exceptions.yaml` and `.trivyignore.yaml`,
  decisions/2026-11-03-shaded-jackson-in-hazelcast.md). Hazelcast ships no OSS patch releases, so the fix comes
  with its next minor; asked on hazelcast/hazelcast#26597. When it ships: bump `hazelcast.version`, delete the
  entries, and keep `ShadedJacksonReachabilityTest` while any shaded jackson remains. If it has not shipped by
  2026-12-03, the build's security job fails on main (and `just audit-jar` locally), and the exception needs re-examining, with the test still green, or
  another route: an unaffiliated fork that re-shades jackson 2.21.7 / 3.1.7 ("Opencast", its own Maven
  repository) is advertised in those threads, and taking it would change the provenance of the store's core
  dependency, which is Jody's call.
- **Gates that depend on the advisory database** (2026-11-03, #28): `just audit-jar` runs trivy against its
  current database, so a new advisory turns `just gates` red on main, and on every land, with no stratum
  commit, like the tacplus patch did (#20). That is the point of the audit, but a land blocked by an advisory
  in an unrelated jar may want a looper rule: whether a newly red audit blocks unrelated lands, or is
  triaged as its own bug first. Since #36 the scan is the build's security job's (looper#147), not `just gates`'s,
  so the rule would be the looper's.
- **Per-package exceptions in the security job** (2026-11-14, #36): `security-exceptions.yaml` matches an id on any
  package, while `.trivyignore.yaml` scoped each jackson advisory by purl to the shaded copies, so the same CVE on
  the unshaded jackson 2.18.12 (the jackson-bom pin, #8) would now be accepted too (it is not affected today, and
  each reason names the shaded packages). And the entries are kept twice, for the job and for `just audit-jar`. A
  `purls:` (or `where:`) key in the looper's exception form would restore the scope, and `audit-jar` could then read
  the one file. That is a tacplus-dev/looper change.
- **Stored rows keep the write's `trace_id`** (2026-11-03, #29): the trace decision
  (tacplus-dev/roadmap decisions/trace-propagation-2026-11-03.md) clears field 200 on every store, the record
  plane and redo included. Records already carry it (`LetsEncryptCert.trace_id = 200`), and
  `RecordStore.commit` puts `op.item` into the map and its bytes into the `RedoChange` value as they came.
  tacplus-dev/tacplus#313 clears it on generated storage paths (tacplus v2.6.4; stratum's pin, 2.6.15, is past it). Now
  check with a raw map read
  and a redo tail whether the generated query plane clears it before the `RecordOp`. If it doesn't,
  `commit` (and `Replay.apply`, for rows logged before) should clear it, with a test.
- **Does a watch event carry the write's trace?** (2026-11-03, #29): a commit publishes
  `ChangeFeed.Committed` (a Java object with no trace) on the Hazelcast topic, and each watcher turns it
  into a `...WatchEvent`, which has field 200. That event is caused by the write but sent on the watcher's
  stream. The decision doesn't say whose trace it carries: the write's (copy it through `Committed`), the
  watch request's, or none. It needs a ruling before stratum sets it.
- **A forwarded Get drops its `trace_id`** (2026-11-03, #29): `RecordStore.get` forwards to the sequencer
  as `SequencerCall.get(type, key, namespace)`, and the trace isn't in it. That's harmless today, because
  the sequencer's `getHere` makes no further call. If it ever does, carry the request's `trace_id` in the
  call, the way `SequencerCall.apply` carries the whole request. Filed as a bug, #37 (2026-11-16, nightly scan):
  the decision makes no "harmless" exception, and `Get<T>Request` already has field 200.
  **Done** (#37): the generated `Get<T>` passes `req.getTraceId()` to `RecordStore.get`, and `SequencerCall`
  carries it to the sequencer's `getHere`; a single write's one-op Apply now carries its request's `trace_id`
  too. `RecordStoreTest` asserts a forwarded Get's and Apply's `trace_id` arrive on the sequencer.
- **A "Trace propagation" section in the README** (2026-11-05, nightly scan; tacplus-dev/looper#51, #29): the
  nightly scan reads the README's "Trace propagation" section, and there is none (nor "Security checks", see
  above). `looper-trace check` reads no Java (`pass (0 handlers, 0 findings)`, 42 Java files not checked), so
  every run re-derives the handlers by hand. A short section would save that work: the only downstream calls
  are the redo's `Append` and `Replay` (`RecordStore.commit`, `catchUp`, `GrpcRedoLog`), plus the Hazelcast
  forward to the sequencer (`SequencerCall`). It would also say which carry the write's `trace_id`, which are
  marked `// trace: unrelated:`, which wait on tacplus-dev/tacplus#327 in a release with a build image (v2.7.1, tacplus-dev/tacplus#954), and which tests assert it.
- **tacplus: a member port forward that re-resolves its remote** (2026-11-06, #17): `MemberPort.forward`
  takes an `InetSocketAddress`, so Stratum resolves each other member's name (`stratum-<i>.stratum`) once,
  at start. A peer pod that comes back on a new IP, or whose name does not resolve yet when this member
  starts, stays unreachable through that forward until this member restarts. A forward by host and port,
  resolved on each connection, would follow the StatefulSet. Needs a tacplus issue (a Java chassis change;
  the generated `MemberPort` is not Stratum's to edit).
- **Run the generated ServiceManager's member port wiring in a test** (2026-11-06, #17; tacplus
  KNOWN_TEST_GAPS MP-1): `TenantMemberAdmissionTest` drives the generated `MemberPort` itself with a fake
  kernel (a test CA, signing key and minter), as tacplus's `cross-test/memberport` does. Neither runs
  `ServiceManager.startMemberPort` (the `member:stratum` token from the identity manager, the JWKS watch, the
  auto-TLS certificate) against a kernel: MP-1 names Stratum's adoption as one way to close it, which needs a
  fake kernel that mints `member:<svc>` (kernel#30) and serves ManageCert, or a test against a deployed one.
- **Kernel's members behind the same member port** (2026-11-06, #17): kernel's Hazelcast member traffic is
  plain and unauthenticated (tacplus-dev/kernel#24, kernel PROPOSALS.md). `MemberNetwork` (the per-member
  loopback alias, forwarded to each peer's member port) is the glue kernel would need too; if both use it,
  it belongs in tacplus's generated member port rather than in each service.
- **Watch the seed members, not only read them at start** (2026-11-07, #26): the member reads its tenant's
  `StratumTenantConfig.seed_members` once, when it starts (the generated watch's cache, else one GetAll), and a
  changed list applies at the next start, as `Config.seed_members` did. Subscribing to the generated
  `ConfigState.tenant_configs` watch could log, or report in health, a list that no longer matches the one the
  member joined, so a scale-up the operator delivers is visible before the rolling restart.
- **The deterministic security floor does not reach stratum's Java yet** (2026-11-15, nightly scan;
  tacplus-dev/looper#49, looper#147): the build pipeline's report for main (run 20261115T112313Z) counts 0 findings,
  but lists osv-scanner as "transitive dependencies not resolved" (it resolves `server/pom.xml` against the
  registry, where the reactor's `stratum-model:1.2.0-SNAPSHOT` is not) and SpotBugs as "the gates compiled no
  target/classes", and the jar scan has a jar only when the gates built one (#36). So none of the floor's SCA or SAST
  sees stratum's dependency tree or bytecode, and the tree check is still by hand: this scan installed model and
  codegen with `-Dtacplus.skip=true` into an empty repository, listed every scope's dependencies (153 artifacts) and
  queried OSV (clean), and read the plugin realms under `mvn -X` (only #34's install plugin). looper-scan could
  resolve a Maven reactor by installing it first, or read `mvn dependency:list`. The scan also cannot run
  `just gates` or build the jar itself: `tacplus` in its image runs the build through the Docker API, and the scan's
  `docker` is the brokered CLI (looper#68). Needs a looper issue.
- **Move the tacplus.lock pin with the 2.6 line's patches** (2026-11-15, nightly scan; #32): `tacplus.lock` pinned
  2.6.1 (2026-11-07), and only `tacplus pin` in a commit moves it; the line was at v2.6.12 (2026-11-14). #26 moved
  it to 2.6.15 (2026-11-28), the first 2.6 patch with tacplus#352's registered slice fields. The patches it skipped
  carry changes to the Java chassis stratum generates with: v2.6.7 (the GCS archive's google-cloud-storage
  2.76.0, guava `-jre` and the OpenTelemetry BOM pinned, tacplus#263: the tree behind #8, #15 and #19) and v2.6.9
  (outbound-deadline asserts the leaf receives the root's trace_id, tacplus#310). The scan's pin rule reads the
  MAJOR.MINOR floor, so a stale patch is reported nowhere. Who moves the pin and when (the looper re-pins on each
  patch of the line, gates and release included; or the scan files a `bug` once the pin lags the line) is Jody's
  call: the pin exists so that a new patch never reaches main without a commit (#32).
- **Move the base image's digest, and its baseline with it** (2026-11-17, #40): the `Dockerfile` pins
  `gcr.io/distroless/java21-debian13` by digest, moved by hand in a commit when distroless publishes fixes (#39's
  HIGH expat and util-linux among them). looper-scan names an image finding by its reference, digest included, so
  `security-baseline.json` has to move in the same commit (`looper-scan baseline` over a scan of the new digest). If
  it doesn't, the next nightly reports every unfixed advisory as new again. A bot, or a nightly check that `latest`
  has moved past the pin, could open that commit and file a `bug` when the new digest fixes a HIGH. Without one, a
  fixed base reaches main only when someone notices.
- **Scope the jackson exceptions by `where`** (2026-11-28, #40): looper-scan now warns that each of the eight
  jackson entries in `security-exceptions.yaml` (#28) has no `where`, so it accepts its id in every file, not only
  in the jackson Hazelcast 5.7.0 shades. A `where` glob on the release jar (`server/target/stratum.jar`, looper#182) would
  scope them the way `.trivyignore.yaml` scopes them by purl. They expire 2026-12-03, so the re-examination that
  expiry forces is the natural time to add it. The build's report of 65921d5 (2026-11-28) finds the same shades in
  `model/target/stratum-model-1.2.0-SNAPSHOT.jar` as well as in `stratum.jar`, so a `where` on the release jar alone
  would leave the four model-jar findings of each id unaccepted. Scope the entries to both jars, or keep Hazelcast out
  of the model jar's shade. (nightly scan, 2026-11-29)
- **Scan `ci/trivy.sh`'s trivy as CI tooling** (2026-11-29, nightly scan; tacplus-dev/looper#225, #226): the
  build's security report of 65921d5 has 0 CI-tooling findings, but `ci/trivy.sh` installs trivy 0.76.2, the
  newest release (2026-11-05), for `just audit-jar` and `ci/gates.sh`'s `TRIVY_BIN`. `govulncheck -mode=binary` on
  that release's checked archive reports 5 reachable advisories: GO-2026-6975 (otel 1.46.0, fixed 1.47.0),
  GO-2026-6974 (otel/sdk and otel/trace 1.46.0, fixed 1.47.0), GO-2026-6865 (klauspost/compress 1.20.1, fixed
  1.20.2), GO-2026-6859 (net/http go1.27.3, fixed go1.27.4) and GO-2026-5932 (x/crypto/openpgp 0.58.0). No trivy
  release fixes them yet. The tool-advisory job (#226) only sees binaries the report scans, so it has nothing to
  move or except here. Either looper-scan should treat `ci/trivy.sh` as a CI tool script (it isn't `ci/tools.sh`),
  or stratum should install trivy through a `ci/tools.sh`. Then the next trivy release gets moved, and an advisory
  still open gets an exception that expires. It needs a looper decision, so it isn't filed as a stratum bug.
- **Who may write a tenant's pushed config slices** (2026-12-01, #62): `configpush.TenantSliceRecord` rides the
  `query` trait's S2S half with the trait's audience, `auth_services: ["stratum"]` (`proto/vservices/query.proto`),
  so today no other service can write the kernel's slice: Skipper and kernel#35's per-field writer need to be
  admitted before any tenant can be signed into on kernel#70. Adding them to the trait opens the S2S half of the
  whole record plane, every record type, to them. Narrower would be a write audience of the injected record's own
  (`config_push` naming its writers), which is a tacplus change (tacplus#927's contract gives it the trait's).
  Needs a decision: widen the trait, or ask tacplus for the narrower grant. docs/CONFIG_PUSH.md says which.
- **A watch snapshot's revision after a replay** (2026-12-01, #62): `Watch<T>Changes` answers its snapshot at
  `ChangeFeed.lastRevision(type)`, which counts only what this member's feed delivered: after a replay, or on a
  member that joined after the last write, it is 0 though the rows have revisions. #62 fixed it for
  `TenantSliceRecord`, whose config push feed puts every entry at that revision (0 is refused), by taking the
  highest entry revision too (`RecordStore.revision`). Other types' watchers get 0 as their resume point, which
  replays from the start: harmless, but wrong. The same max in the generic watch, or the store recording the
  replayed revisions in the feed, would make it right for all.
- **Builds still float on letsencrypt's head** (2026-12-02, #69): #69 pins kernel, eventbus, opa and oauth
  in `test-depends` to their newest lines on tacplus 2.6, because opa's head moved to 2.7 and stopped every
  `just generate`. letsencrypt, the test fixture that brings them in, has no release tags, so it is still
  fetched at its head: when its floor moves past the line stratum pins, or it gains a depends, the gates go
  red again with no change here. letsencrypt should cut releases, so that stratum can name `letsencrypt@X.Y`.
  For the long term, tacplus could resolve a depends at the newest tag whose floor the running compiler
  meets, not at its head (#67's option 2). That change would cover every release line in the fleet, so it needs a tacplus issue.
- **Who reads the system Stratum's accounting** (2026-12-03, #24): `QueryAccounting` and the record's `s2s_read`
  admit the Skipper only, because a tenant's accounting reaches the Admiral through its Skipper's channel
  (decisions/skipper-and-admiral-2026-11-01.md). The system Stratum has no Skipper, so nothing reads the
  system's own accounting yet. Naming `admiral` there would also admit it to every tenant's Stratum, since the
  tenant door admits `/system`. A per-tenant grant (the Admiral on the system Stratum only) needs a
  tacplus feature or a decision.
- **Accounting by trace id** (2026-12-03, #24): the issue asks for queries by request or trace id, but the
  accounting record carries `request_id` only. tacplus 2.8's `accounting.Event` has no trace id, and a store
  clears field 200. Adding a `trace_id` to the record (its own field number, filled by the sink) is tacplus's
  change, tacplus#273's follow-up; then QueryAccounting takes it as one more criterion.
- **The accounting hot tier is scanned, not indexed** (2026-12-03, #24): the sweep selects the hot records
  past the window, and QueryAccounting the hot records that match, with a predicate every member evaluates over
  its whole partition of the map. That is fine for an hour's records. For long windows or high volume, a
  Hazelcast index on `timestamp_ms` and the criteria (an attribute extractor over the proto row) would make
  both a lookup.
- **The accounting index lives on the sequencer alone** (2026-12-03, #24): its memory and every
  QueryAccounting land on one member, and every replay (a start, a takeover, a catch-up after an unacked write)
  re-indexes every record past the window. Partitioning the index by Hazelcast partition owner would spread
  both, at the cost of rebuilding a partition's slice on migration. Worth it once a tenant's retained
  accounting outgrows one member.

## Promoted / declined

- **Call redo as the `/system` service on tacplus 2.6.16, and release it** (#54): approved for Jody 2026-11-28 and
  built: #53 landed the relock and the unrouted `GrpcRedoLog`, #54 the test that the append and the replay name no
  tenant (`GrpcRedoLogTest`); it is released as the 0.2 line's next patch. Its deploy moves with tacplus-dev/redo#19.
