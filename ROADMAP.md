# Roadmap: stratum

Owned by Jody; changed only by an agent at Jody's request. Loopers propose in PROPOSALS.md.

## Now
Stratum is the platform's record store: it hosts the tacplus-declared records (`(spec.record)`) and serves the record query plane.
Unreleased; tacplus floor 2.4 (#1). The code is still the pre-2026-10-25 design (writer/search roles, volumes, bus ingest).
The platform's highest priority: the per-tenant, in-memory rebuild (#2), on the path tacplus#163 → redo#1 → #2.

## Next
- Accounting store: ingest accounting events per tenant, hot in memory for a window, then the Lucene index on se (#24) (Jody, 2026-11-01)
- Seed members and member role in Config, not env (uni-config, operator#17) (#23) (Jody, 2026-11-01)
- Add a `just gates` recipe (#13)
- Bump logback to 1.5.38 (#12)
- Javalin 6.7.0 / Jetty 11 advisories: drop Javalin or move to Javalin 7 (#11)
- Hazelcast 5.5.0 CRITICAL advisory: bump to 5.7.0, now or folded into #2 (#10)
- Remove unused calcite-core (#9)
-  (#26). Agent, at Jody's request, 2026-11-06.
- Call redo as the `/system` service on tacplus 2.6.16, released (#54; for fleet-seatrials#3; Jody 2026-11-07). Hub, on its recommendation with Jody's standing agreement (tp-act-on-recommendations), 2026-11-27.
- A tenant's Stratum pushes the kernel its sign-in settings: tacplus 2.8 and (spec.record_store).config_push ([#62](https://github.com/tacplus-dev/stratum/issues/62)). Part of kernel#70 (per-tenant sign-in settings), approved and in the first release's scope; hub, 2026-12-01, under Jody's "I think we need all of this. And we should do it in parallel". Removed again 2026-12-22 by tacplus-dev/kernel#134: kernel keeps the settings itself.
- Inherited (looper#264): tacplus.yaml: declare fleet-built: true (a fleet builds stratum against its merged protos) (#76), the other half of tacplus-dev/tacplus#1038, which is approved; its approval came with it (looper#342). The looper, 2026-12-03.

## Later
- Per-tenant, in-memory Stratum (#2); durability is now the tenant's local journal on tacplus's diskstore, not the redo service (#87; Jody, 2026-12-18)
- Release: tag v0.1.0 and publish the image (#3), after tacplus-dev/looper#12
- Port SeaBeam stratum 864f70f2..6cb0d4fb (#5), after #3
- Bump Bouncy Castle to 1.86 (#7), after #13
- Pin jackson-bom 2.18.12 (#8), after #13
- Base image to distroless java21-debian13 (#14), after #13
- Cross-cluster black box: layer-4 path, member discovery and member certificates across clusters (tacplus-dev/roadmap:decisions/stratum-per-tenant-2026-10-25.md, Open)
- Region failover: active/passive clusters, passive Stratum tails the redo, witness lease (tacplus-dev/roadmap:decisions/stratum-per-tenant-2026-10-25.md, Kept for later)
- Transactions across maps (tacplus-dev/roadmap:items/stratum-transactions.md, held)
- Multi-cluster (tacplus-dev/roadmap:items/multi-cluster.md, held)

## Not doing
- A disk index, cold rows, eviction or tiering in 3.0: Stratum stays in memory, and its journal on each member's own volume is for durability and recovery only; those are the next generation (#87, #88; Jody, 2026-12-18). Superseded: "durable state in Stratum: durability is the redo service" (decisions/stratum-per-tenant-2026-10-25.md).
- Ingest from the event bus: records are written through Stratum's own generated API; eventbus is no one's database (decisions/stratum-per-tenant-2026-10-25.md)
- Replacing Hazelcast: Hazelcast stays in Stratum (decisions/platform-direction-2026-10-23.md)
