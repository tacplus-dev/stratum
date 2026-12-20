# Stratum durability contract

Decisions: tacplus-dev/roadmap `decisions/stratum-per-tenant-2026-10-25.md` (per tenant, in memory, stratum#2),
amended by the owner on 2026-12-18 (stratum#87): there is no redo service any more. Each tenant's Stratum runs
three members, every member writes, and each member journals to its own durable claim through the disk
persistence tacplus generates (the Java diskstore). Everything stays resident in Hazelcast and serves reads; the
journal is for durability and recovery only.

## What is durable, and where

**The members' journals are durability. Memory serves every read.**

- A tenant's Stratum holds every row in memory: one Hazelcast `IMap` per record type, each entry's revision
  in `stratum.revisions`, each soft-deleted entry's deletion stamp in `stratum.deleted-at`, and the store's
  place in the log in `stratum.meta` (`server/src/main/java/com/github/tacplusdev/stratum/store/RecordStore.java`).
  Every row stays resident. Every read, query and Watch is served from memory. There is no eviction, no cold
  row and no disk query path.
- Every member keeps a full copy of the tenant's journal on its own volume (`store/MemberJournal.java`), and
  every write owed LOCAL is on **W** members' disks (`local_journal.min_durable_copies`, default 2 of 3)
  **before** it is applied in memory or answered (`store/ReplicatedJournal.java`). Below W the write is
  refused, never degraded.
- Every member journals every logged write, not only the partitions it owns or backs up: a write is one
  line, kept all or nothing, whichever partitions its rows live in, and a member can rebuild the whole tenant
  from its own disk.
- A member's journal is a **baseline** (`stratum.baseline`: the tenant's whole logged state at a seq) and a
  **tail** (`stratum.<epoch>.<seq>.log`: one line per Apply after it). Both are written only through the
  generated diskstore: the baseline with `Snapshot.writeSnapshot` in strict mode (any failed `fsync` fails
  it), each line with `AppendLog.append` (forced before it returns). Their content is the proto messages
  `JournalBaseline` and `JournalLine` (`proto/services/stratum.proto`), as JSON through the generated helpers;
  each line carries the CRC-32C of its operation. The sys `redolog` messages are only the journal's
  operation format. Stratum declares no s2s client of `redolog.Redo` and reaches no redo service.
- **Next generation, dormant.** The Lucene disk tier (`store/LocalRecordIndex.java`, built only over the
  test-only `store/LocalRedoLog.java`) and the cold-row branches in `RecordStore` (every `localIndex != null`
  branch) stay in the code, unwired. Eviction and tiering are the next generation's design (stratum#88).

## Members and claims (what the operator provides)

The operator renders all of this. Stratum refuses to start without the config, the mount and the tenant
identity, and refuses a member count and W it cannot make safe.

| Requirement | What | Checked by Stratum |
|---|---|---|
| Members | N members per tenant: a StatefulSet of 3 replicas, `seed_members` naming all of them by their pods' stable DNS names. N is the number of seed members. | N and W must satisfy 1 ≤ W ≤ N and 2(N − W + 1) > N (`ReplicatedJournal.requireSupported`): with 3 members, W is 1 or 2. Anything else refuses the start. A one-pod dev run (one loopback seed) needs `min_durable_copies: 1`. |
| Config | `Config.local_journal` with `disk_dir`, `max_line_bytes` and `max_checkpoint_bytes` set (the sizes each `assert_ge 1`), and `min_durable_copies` (default 2). `Config` is deployment-wide, so `disk_dir` is the same path in every pod. | Absent: the start is refused. An unset size fails the generated validation. An empty or relative `disk_dir` refuses the start. |
| Claim | One persistent claim **per member** (a `volumeClaimTemplate`), mounted read-write exactly at `disk_dir`, writable by Stratum's user: the release image runs as `nonroot` (uid 65532), so the pod sets `fsGroup: 65532`. The image has no such directory, so a pod whose volume is not mounted refuses to start. Stratum never creates the directory. | `disk_dir` must exist. |
| Claims kept | Every member's claim is kept for the tenant's life (`persistentVolumeClaimRetentionPolicy` `Retain` on scale-down and delete, deleted only with the tenant). A lost claim is tolerated (below), but only W − 1 of them at a time. | A recreated, empty claim is re-based by the next reign; it never counts as holding the tenant (below). |
| Tenant identity | Each claim bound to its tenant, never reused for another. | The first start stamps the volume (`stratum.tenant`, strict snapshot) before the member joins. A volume stamped for another tenant, or holding a journal but no stamp, refuses the start (`MemberJournal.bindTenant`). |
| Single writer | Each claim attached to one pod at a time (ReadWriteOncePod, or ReadWriteOnce on a block volume). | A `FileLock` on `stratum.lock` and one open per JVM. Across nodes it relies on the storage's attachment. A stale member writing after it has been replaced is also refused by the promise (below). |
| Latency | A write waits for the slowest of the W fastest members: the sequencer forces its own line, the others' lines are forced in parallel, one write at a time (no group commit). | Nothing. |
| Readiness | `readinessProbe: grpc {port: 8444, service: stratum.Reign}` (below), `""` for the startup probe, TCP for liveness, `podManagementPolicy: Parallel`, and `publishNotReadyAddresses: true` on the headless service that serves the seed members' DNS names: no member is ready before the first reign, and genesis needs all N to find each other. | Nothing: a member that is not in sync reports NOT_SERVING. |
| Size | Each claim holds the whole tenant: the baseline (every live row) and the tail since the last reign. | A full disk fails the append or the baseline: that member leaves the in-sync set (below). |

`max_line_bytes` is enforced: a write whose journal line would be longer is refused (`INVALID_ARGUMENT`)
before it takes a seq. `max_checkpoint_bytes` is validated and not used: a baseline has no cap other than the
2 GiB a strict snapshot read allows.

## Durability levels

Declared per record type in the proto, as `(spec.record).durability`. Unset is LOCAL.

| Level | Acked when | Survives |
|---|---|---|
| `DURABILITY_MEMORY` | applied in memory; **not journalled** | what Hazelcast's backups survive (one member's loss with one backup); lost at a full stop and with partitions lost to two members crashing at once |
| `DURABILITY_LOCAL` (default) | its line is forced on W members' volumes | any member's crash or restart, a rolling restart, a full stop, and the loss of up to W − 1 claims |

- A write may ask for a higher level than its type declares, never a lower one. An `Apply` over several
  entries is owed the highest level of its types and of what it asked for; it is one journal line, kept all
  or nothing.
- There is no REMOTE level: tacplus retired it in 3.0 (tacplus#1275), and the generated request validation
  refuses an undefined level (`INVALID_ARGUMENT`) before the store sees the write. No level survives the
  loss of a zone.
- The answer carries the level the write was acked at (`RecordWriteResult.durability`).

## Reigns

All writes run on the **sequencer**, the oldest Hazelcast member; any member forwards a write to it. The
sequencer drives the log in **reigns**, each with an epoch (`ReplicatedJournal.replay`). A reign starts
whenever the sequencer is out of sync: at a start, after any member joins or leaves, after a failed write, and
when a present member outside the in-sync set answers again. The sequencer asks such members for their status
off the write path (backoff 1 s doubling to 30 s), so a member that hangs without leaving the cluster never
holds writes up.

1. **Promise.** The sequencer asks every present member's journal where it is, then asks each to promise an
   epoch above every promise it has seen. A journal promises durably (strict snapshot `stratum.promise`) and
   answers with its place (epoch, last seq, initialized) in the same step; from then on it refuses lines and
   baselines of a lower epoch. A refusal means a newer reign exists: this one stops.
2. **Quorum.** The reign needs R = N − W + 1 **initialized** journals (R = 2 with N = 3, W = 2). Since
   R + W > N, every acked write is on at least one of them; since 2R > N, no two reigns hold the same epoch.
   A recreated or quarantined claim is not initialized and does not count. The first reign (**genesis**)
   needs all N members present and no journal holding a write or moved aside as damaged: a reign carries
   the best journal's seq forward, so a journal at seq 0 has never held one, and a damaged one might have.
   If every journal is damaged the tenant does not start empty: it stays UNAVAILABLE until an operator
   restores a journal.
3. **Best journal.** Of the initialized journals, the one with the highest epoch, then the highest seq. It
   holds every acked write, and possibly writes that were never acked (on fewer than W members): those are
   now decided, and applied.
4. **Baseline.** The best journal folded to one PUT per live row is installed, in 4 MiB chunks, on every
   present member that promised, and each starts a new tail with a header line. The members that install it
   are **in sync**. Fewer than W: the reign fails and nothing of it reaches memory, so a line the best journal
   held but fewer than W members did is decided only once W members hold it.
5. **Rebuild.** The store receives that baseline as one snapshot (each row once, at its final value, with its
   revision and deletion stamp, and the revision floor, below) and removes every logged row it does not hold.
   Every reign rebuilds, even when the store's own place in `stratum.meta` was lost, so partitions lost when
   two members crash at once come back from the journal. MEMORY rows are left as they are.

Until a reign succeeds, writes answer UNAVAILABLE.

## Readiness (stratum#102)

A member reports grpc.health.v1 service **`stratum.Reign`** on the chassis's shared health manager (the one
behind the plaintext probe port), through the generated `ServiceManager.setServiceServing`
(`StratumHandler.ReignReadiness`, from the keeper thread, after every reign attempt and every second). A
reading or a report that throws is logged and retried; it never stops the keeper, and a reading that throws
reports NOT_SERVING.

- **SERVING** while its journal holds the baseline of the reign the sequencer last completed and every line
  since (`ReplicatedJournal.ready`, `MemberJournal.ready`): once W members hold a reign's baseline and the
  store has it, the sequencer tells each member that installed it that the reign is complete. When that
  call to one fails, the sequencer calls it again in the background, 1, 2, 4, 8 and 16 s later and then
  every 30 s, until the member is told, while the reign lasts and the member stays in sync (its reads wait
  for it, below). No reign follows and writes go on. Until it is told the member reports NOT_SERVING.
- **NOT_SERVING** before its first such reign (a restarted member holds an older reign's journal until a
  reign re-bases it), after a line its journal fails or refuses, after it promises a newer reign, and while it
  installs another baseline. The sequencer is also NOT_SERVING while a reign is pending (a member joined or
  left, or a write failed) and while its own journal is out of sync.
- Until the first report the name answers NOT_FOUND, which the kubelet also treats as not ready. `""` keeps
  its meaning (the handler has started), so a startup probe does not wait for genesis, which needs every
  member present.
- The operator probes it: `readinessProbe: grpc {port: 8444, service: stratum.Reign}`, `""` for the startup
  probe and TCP for liveness, `podManagementPolicy: Parallel`, and the headless service that serves the
  seed members' names sets `publishNotReadyAddresses: true` (no member is ready before genesis, which needs
  all of them to find each other). A rolling update then waits for each replaced
  member to be back in the in-sync set before it takes down the next one.
- A member learns that it left the in-sync set only from its own journal: a member the sequencer dropped
  because a call to it failed or timed out still reports SERVING until the next reign's promise reaches it
  (the sequencer starts that reign once the member answers its status probe, above).

## Journal I/O is never interrupted

Every file operation of a member's journal (reads, appends, baselines, promises, directory syncs) runs on
the journal's own thread (`stratum-journal-io`), which nothing interrupts; callers wait for it without being
interruptible and keep their interrupt. An interrupt during a `FileChannel` read, write or force closes the
channel: it would fail an append or a reign, or make a healthy journal read as damaged and be moved aside.
The callers include the keeper thread, which shutdown interrupts, the member's executor threads, and the
watch drain's floor waits (which also run on the store's `stratum-feed-hold` thread, below). The thread is
stopped with `shutdown()`, never `shutdownNow()`.

## The write path

1. **Admit.** Refused before it takes a seq or a revision: `UNAVAILABLE` (retry) while no reign holds W
   members or a new one is pending (a member joined or left, a write failed), `FAILED_PRECONDITION` if a
   reign holds and fewer than W members are in sync (`QuorumGate.require`; a defensive check, since a write
   that fails below W starts a new reign), `INVALID_ARGUMENT` if its line could exceed `max_line_bytes`.
2. **Locks.** Take the lock of every entry the operation touches, in the canonical order (record type full
   name, then key; `store/EntryId.java`).
3. **Conditions.** Check every op against the stored rows. One failure refuses the whole operation.
4. **Append.** Assign the revisions and the next seq. The line is sent to every in-sync peer (one ordered
   sender per peer) and then appended and forced on the sequencer's own journal.
5. **Ack.** The write waits (at most `write_ack_timeout_ms`) for W members, the sequencer always among
   them, to have it on disk. The sequencer's own failure refuses the write even if W peers hold it. The
   sequencer's own force runs in the write path and is not bounded by the timeout: a hung disk there holds
   its writes.
6. **Apply.** Write the maps, in seq order. **Publish** to the change feed. **Answer** the revision and the
   acked level per op.

Nothing can read or watch a write before W members have it on disk.

### The answers

| Answer | When |
|---|---|
| `ALREADY_EXISTS` | `InsertIfAbsent` on a present entry |
| `ABORTED` | `ReplaceIfUnchanged` on an entry whose revision (or stored row) is not the expected one; a config-push `UpdateTenantSliceRecord` or `DeleteTenantSliceRecord` whose `expected_revision` is not the stored one |
| `NOT_FOUND` | `ReplaceIfUnchanged` or `Delete` on an absent entry, or on one held to another namespace |
| `PERMISSION_DENIED` | `Put` over an entry held to another namespace |
| `INVALID_ARGUMENT` | an empty operation, one naming an entry twice, or one whose line would exceed `max_line_bytes` |
| `FAILED_PRECONDITION` | a reign holds and fewer than W members are in sync (nothing written) |
| `UNAVAILABLE` | the append was not acked by W members (the sequencer among them) in time; no reign can hold W members (nothing written, no seq taken); a reign is pending or under way; the store has not replayed yet |

**UNAVAILABLE after an append means the outcome is unknown.** The line may be on some members' disks. It is
not applied now; the next reign decides it: if the best journal holds it, it is applied. A retried
`InsertIfAbsent` can answer `ALREADY_EXISTS`, and a retried `ReplaceIfUnchanged` can answer `ABORTED`. A caller
that retries should read the entry back when that matters.

### Failures

- **A peer fails an append** (I/O error, full disk, crash): it leaves the in-sync set. The store keeps
  writing while W members remain in sync, and a reign re-bases it once it answers the sequencer's status
  probe (backoff 1 s doubling to 30 s).
- **The sequencer's own append fails**: the write is refused and the next write starts a reign. A torn line
  left by the failure is dropped when the journal is read again; a complete one is kept and decided by the
  reign like any other.
- **A process dies mid-append**: at open, a torn last line is dropped (`AppendLog.scanLines`); a complete
  line no other member has is kept, and decided by the next reign. No operator recovery is needed.
- **A journal fails verification** (bad checksum, a seq gap, a line of another epoch, an unreadable
  baseline, or an I/O error reading it): it is moved aside (`*.damaged-<ms>`, kept for inspection), the member
  starts uninitialized, and the next reign re-bases it. Its promise is kept, and so are the moved files, which
  bar a genesis (above). An unreadable promise or tenant stamp refuses the start. Lines are read with the
  format's bound, not `max_line_bytes`, so lowering the limit never makes a journal unreadable.

## Recovery scenarios

| Event | Result |
|---|---|
| One member crashes or restarts | The others hold W: writes go on after one reign. The member is re-based when it returns. |
| Rolling restart | One member at a time: writes go on throughout, with a reign at each leave and join. |
| Full stop and start | The first reign with R initialized journals present replays the best one: every acked write, every delete, every revision. |
| One claim lost (recreated empty) | The other two hold every acked write (any two of three include one that holds it). The empty claim does not count toward R and is re-based. |
| Two members lost at once | The survivor alone is not R: writes answer UNAVAILABLE until one returns with its claim; then the maps are rebuilt from the journal. |
| W claims lost | Acked writes held only by them are lost. Outside the contract. |

## Start: replay and revisions

Every start opens the member's journal first, before the member joins, binds it to the tenant and reads it
(verifying every line). Until the first reign finishes, reads and writes answer UNAVAILABLE
(`RecordStore.readable()`).

Each entry's revision is restored from the journal, and the next revision continues past the highest seen,
which includes the **revision floor** (#82): the entry `stratum/revision-floor`, raised 1024 past a write's
revisions in that write's own line (`REVISION_FLOOR_STEP`). A reign resumes above the floor, so it skips at
most that many revisions. A MEMORY write's revision is never in the journal.

A reign reads the best journal whole and rewrites every member's baseline, so its time and memory grow with
the tenant's live rows plus the tail since the last reign, and every membership change costs one baseline
write per member.

## Members, zones, footprint

- Hazelcast holds the maps, serves the generated query plane and carries the change feed and the journal
  calls between members (the executor `stratum.journal`). `STRATUM_BACKUP_COUNT` and `STRATUM_ZONE` set the
  maps' backups; the journals do not depend on them.
- No eviction. Each tenant's whole dataset stays resident, and the memory request is sized for it
  (`hazelcast_memory_mb`), plus a reign's copy of the journal.
- The members are found through the tenant's own `StratumTenantConfig.seed_members` (#26), served to each
  instance pinned to its own tenant (#50).
- Member traffic never crosses the network as Hazelcast's own (#17): Hazelcast binds to loopback behind the
  generated member port (tacplus#212).
- The cluster name is `stratum-<tid>`, the tid taken from the instance's own SPIFFE identity (#18).

## Watch

`Watch<T>Changes` exists on every record type (`ChangeFeed.java`).

- **Only applied writes**, which are only writes W members hold. A refused write is never delivered.
- **Revision order**, on a Hazelcast reliable topic (`stratum.changes`).
- **Snapshot, then changes.** A watch from 0 sends the rows in memory, then the changes after the feed
  revision read before the scan. For a type with no namespace that revision is raised to its rows' own
  revisions, read after the scan, since a replayed or newly joined member's feed has delivered none of them;
  but never past the store's last applied revision read before the scan (`stratum.meta`, `last_revision`).
  The store applies writes in revision order and sets that revision only once a write's rows are in, so the
  scan holds every change at or below it. A change that lands during the scan is above it, and the feed hands
  it on: a row's revision read after the scan alone could skip it.
- **A snapshot is complete at a positive revision on every member** once anything was written. On the
  production journals its revision is at least that last applied revision read before the scan, on every
  resident type, so after the last row of a type is deleted the empty snapshot is at or above the deletion,
  also on a member that did not run the replay (every other member after a full restart, or one that joined
  later), whose feed has delivered nothing. At revision 0 a receiver would keep the rows it holds
  (tacplus#1277). The generated watch hands an empty snapshot as an empty iterator, never null. Like the
  feed's own cursor, this relies on the maps holding every applied row, which a loss of partitions (two
  members lost at once) breaks until the next reign's replay rebuilds them: reads are refused until then
  (below, Reads wait for the reign).
- **A watch the store ends is woken at once**, idle or not: every end (a reign's reset, a gap in this
  member's topic, shutdown) goes through the subscription's end, which wakes its reader, so the store's own
  config push feed, which no write wakes, watches again and gets a fresh snapshot (`ReplicatedJournalTest`
  runs the reign's reset).
- **Resume** within the last 4096 changes per record type (`ChangeFeed.HISTORY`); older is `OUT_OF_RANGE`.
- **A reign restores rows, not their change history.** A watch resuming from a revision issued before it is
  answered `OUT_OF_RANGE` (`RecordStore.watchRevision`), and re-watches from 0. The sequencer publishes
  the replay floor in `stratum.meta` for every member, separately from the durable revision floor. Watches
  retry with `UNAVAILABLE` until it is published. A cursor ahead of the snapshot also gets `OUT_OF_RANGE`,
  including a nonzero cursor on a new, empty store. If a sequencer loses the previous replay marker,
  it skips the revision just above the reserved range, which a cold snapshot could already have used.
- A watch is held to the caller's namespace; a fleet-wide (`/system`) caller sees every namespace.

## Soft-deletion expiry and purge

stratum#89, decision D5 (a hidden row never comes back). The sequencer stamps deletions over any journal
(the replicated journal in production; the in-memory test log stamps nothing). Each generated record type
with a `(spec.deleted_flag)` field passes its `(spec.record).residency.deleted_max_age_seconds` as its
grace (0 or unset: tacplus's default, 2592000 s, thirty days), so its soft deletions expire and are purged.
A type with no flag has no soft deletion and passes none, and code generation refuses a flagged type at
`DURABILITY_MEMORY`, whose rows and stamps the journal never holds. No record type in this repository's
generation declares the flag today, so nothing expires here yet. A type that gains one expires from then
on: a deletion stamped longer ago than its grace is hidden at once and purged by the next sweep (a fresh
3.0 deployment has none, D8). A grace that the record declares but code generation cannot read as one plain
decimal value, or one too large to be milliseconds, is refused, never defaulted.

- **The stamp.** Every flagged write of a row records the store's time in `RedoChange.deleted_at_ms`, so the
  stamp is the row's last write, the delete write's `(spec.store_epoch)` that spec.proto measures
  `deleted_max_age_seconds` from: a row written again while deleted keeps its full grace from that write.
  It is journalled with the row, kept with it in memory in `stratum.deleted-at`, folded into every reign's
  baseline and restored by every reign. A row's deadline is that stamp plus its type's grace. A row with no
  stamp (written before stamping existed) never expires until it is written again while flagged. A row
  rewritten while deleted before every flagged write stamped (stratum#89's first cut) keeps its first
  write's stamp until its next write; no generated type declared the flag then.
- **The store's time** is `max(floor, now)`, with a forward jump of `now` bounded (below), and reading it
  raises the floor. The journal holds the floor as a `stratum/clock-floor` entry. It rides on every local
  append when the time has advanced, and before any answer that hides a row it is appended alone unless the
  journal already holds a floor at or past that row's deadline, so after a restart the store's time starts
  at least where every hiding decision was taken. A clock stepped back, or a restart with the wall clock
  behind a deadline, shows nothing again. The floor counts as held only once W members have its line, like
  any write, so the best journal of every later reign holds it; a reign's baseline folds the entry's latest
  PUT whole, with the `deleted_at_ms` that carries the floor, and every reign starts the store's time at
  least there, on whichever member is the sequencer. Only the sequencer's time is journalled, so only it
  decides expiry: a List or a Watch on another member holds back a row its own time finds expired and asks
  the sequencer (`RecordStore.holdUpTo`), which answers the latest time up to that deadline that its own
  time has reached and the journal holds; only rows within it are left out. Before it answers anything that
  hides a row, the member publishes the acked floor in `stratum.meta` (`clock_floor`), and every other
  member's time is floored there, so no member whose clock is behind shows a row a reader was told is
  hidden while `stratum.meta` keeps the floor. The publish runs once the answering thread holds no part of
  the store's gate; for a watch drain it runs on the store's `stratum-clock-floor` thread, so the drain
  makes no Hazelcast call. If the publish fails, the answer that would hide the row fails UNAVAILABLE in its
  place (a watch ends with a message that says nothing about expiry), and its retry publishes again. So
  every hiding answer costs a `stratum.meta` read and depends on that map being available (D5 over
  availability). Each publish reads `stratum.meta` first, so a floor the map lost is published again
  before the next hiding answer; until then (or the next replay) a member whose clock is behind may show a
  row hidden before the loss. Reads that hide nothing never publish, so they never fail on it. Nothing else
  answers a row hidden, so a failed publish needs no retry of its own. Every replay publishes the journal's
  floor again before the store serves (`stratum.meta` may have lost it), and a failure fails the replay. A
  new journal has no floor, so its first reading is believed: a tenant created while the clock is far ahead
  keeps its store time there until real time reaches it (deletions expire late meanwhile), and the only
  remedy is editing the journals. A journal written before this change has no floor entry either (no
  deployment stamps yet, so none needs one).
- **Forward jumps are bounded** by two settings. Between two readings the store's time advances by the
  monotonic time between them plus a slack, which a jump spends. Real time refills the slack at
  `store_clock_catch_up_percent` (default 5 %) of the monotonic time, up to `store_clock_max_forward_ms`
  (default one hour), and a start has none, so restarts add nothing.
  - A wildly future clock moves the store's time at most the bound past where it was at once (past real time,
    unless a new journal believed a future first reading). While it lasts,
    the store's time runs at most 5 % faster than real time: a jump that lasts W moves it at most the bound
    plus 5 % of W ahead, and expires rows that much early. Once the clock is corrected, real time overtakes
    the floor.
  - A restarted store starts at the journal's floor. The floor is journalled only with a write, or with a
    read, page, watch end or history cut that hides a row, so the store starts behind the wall clock by a lag G, the time since that
    last entry (not only the downtime). With a catch-up rate p (5 %) its time then runs at (1 + p) times
    real time until it meets the wall clock, G / p after the restart (20 G at 5 %). Meanwhile every expiry is
    late: a deadline at the restart is reached G / (1 + p) after it, and the lateness falls to zero for
    deadlines G / p after it. A deletion stamped meanwhile has its grace run up to p short. A store idle
    for a month and then restarted is a month behind and expires late for about 20 months. This assumes a
    reading at least every bound / p (20 hours at the defaults); between sparser readings it gains at most
    the bound. A store that only serves reads and watches journals a floor only when it hides a row, so each
    restart takes it back to the same floor F: restarted more often than every (D - F) / (1 + p), a row with
    deadline D never expires (late, never early).
  - Without an outside reference, downtime and a jump look the same, so the rate trades one against the
    other: a higher rate catches up sooner and lets a lasting jump run further ahead. 5 % keeps a lasting
    jump to about an hour per day of it, and makes up a lag of L in 20 L. The bound
    must stay well below the shortest grace, which is days for soft deletion; one hour lets a store absorb
    an ordinary clock correction at once. The monotonic clock does not count a suspended host, so a jump
    after a suspend is caught up the same way.
- **Reads.** Get, List, Count, Sample, the direct row read and every Watch snapshot leave out a row past its
  deadline. One page is one scan of the resident maps at one store time. A later page scans at a later
  time, so a row that expires between pages is left out of the later pages, while a row already returned is
  not taken back, and the total can shrink. A query handle keeps only its filter and namespace, never rows.
  A page applies its filter first and decides expiry only for rows the filter admits, so a row outside the
  query never refuses or delays it. A page that hides a row waits for the journal's floor unless the floor
  is already acked past the deadline (then it waits for nothing), so the first page after a row expires
  pays one append and fsync.
  `RecordStore.revision()` and the maps still hold an expired row; nothing in production reads them to
  answer a client without the check.
- **Writes.** Every local write reads the store's time when it takes its ticket (so a wall clock reading of
  zero or less refuses every local write), and decides each op's expiry before that op's own condition, so
  no other answer describes a hidden row. On an expired row a PUT or an InsertIfAbsent is refused
  (FAILED_PRECONDITION: the key is taken until it is purged), and ReplaceIfPresent, ReplaceIfUnchanged and
  Delete answer NOT_FOUND, like Get. A caller from another namespace gets the answer it would get were the
  row live (PERMISSION_DENIED, ALREADY_EXISTS or NOT_FOUND), which says nothing about the deletion. One
  refused op refuses the whole Apply. So there is no undelete after the deadline, even before any purge.
  When a page hides a row, every write that took its ticket before the page's floor was acked has been
  applied, and every later one reads a time at or past the deadline and is refused. If an earlier one
  changed that row (an undelete decided before the deadline), the page is refused UNAVAILABLE and retried.
  A Get needs no such recheck: it holds the entry's lock from its read to its answer, and a write holds that
  lock from before it takes its ticket until it is applied, so a Get never reads a row that an earlier
  ticketed write is about to change (it waits for that write, then reads its result), and its floor wait
  waits only on earlier turns that cannot hold that lock: writes to other entries, and pages' and other
  Gets' empty turns.
- **Watch.** A committed change whose row is a soft deletion carries its deadline. The feed never hands it
  on at or after the deadline: a subscription that reaches it then ends ("watch again"), and the feed's
  history is cut after it. Both hide the row, so, like a Get or a page, both first wait for the journal's
  floor at the deadline (unless it is already acked at or past it), and a restart with the wall clock
  behind the deadline does not show the row to the watcher's relist. A cut takes only changes whose
  deadline that floor holds; one that expires meanwhile stays, and the subscription ends when it reaches
  it. When the floor cannot be appended or waited for (the sequencer is out of sync or cannot be reached,
  its time has not reached the deadline, the drain was interrupted while it waited, the caller holds the
  store's gate while the floor still needs appending, or the store is shutting down), the watch ends with a message that says nothing about
  expiry. The wait is outside the
  feed's lock, so no delivery waits on the journal; a drain that needs a floor waits for it, and those
  appends queue on the store's one `stratum-feed-hold` thread, never on the drain: the watch runtime
  interrupts a drain when its last watcher leaves. Every journal file operation itself runs on the member journal's
  own thread, which nothing interrupts (above), so an interrupt never reaches a journal file. A resume across any change that can expire, expired yet or not, is
  refused OUT_OF_RANGE and relists, since the row may expire before the watch runtime hands the change
  on; a change that can expire and has left the history (an overflow, a reset, a cut) counts too. That
  check runs before the feed subscription exists, so the subscription checks the resume cursor again and
  ends with OUT_OF_RANGE if the history has since dropped changes after it. The generated runtime shares
  one subscription per scope, so only the cursor of the watch that creates it is checked there; a watch
  that joins an existing scope relies on the runtime's own relist when its cursor is older than the
  oldest change it buffers. A live watch normally takes a change as it is committed, so the feed's check
  mostly catches changes taken late, as after a replay. A replayed delete of a soft-deleted row resets
  every watch, and every reign resets every watch anyway.
  The generated watch runtime (`CollectionRuntime`) buffers each scope's changes and hands them on later,
  to a watcher that has not taken them yet and, replayed, to one that joins the scope. Right before it hands
  a change to a watcher's transport it asks the plane's `WatchSource.deliverable` (tacplus#1303), which
  asks the feed (`ChangeFeed.deliverable`): a change at or before any change of its type whose deadline the
  store's time has reached, or when the store's clock cannot place one, is not sent, and that watcher gets
  the relist signal (OUT_OF_RANGE) instead. So a row's earlier live write, buffered before its deletion
  expired, is not sent either. A change at or below the type's cut-through is rejected too, since every
  overflow, reset and cut of a change that may carry a deadline moves it. A type with no grace passes no
  check (`RecordStore.deliverable`), since none of its changes carries a deadline. The check does not wait for the journal's
  floor: rejecting reveals nothing, and the relist's snapshot hides the row only as every read does. The
  guarantee ends at that hand-off: a frame the transport has already taken is not recalled. Each snapshot
  item of a `Watch<T>Changes` is checked the same way right before it is sent (`WatchSource.itemDeliverable`,
  tacplus#1321; `RecordStore.itemDeliverable`). If it fails, the item is not sent and the watcher gets the relist
  signal, with no later item and no snapshot_done. While the row still holds the item's bytes, its stamp
  decides: the item fails once the store's time has reached the row's deadline. Once the row has changed since
  the snapshot read it, the item fails when the row is gone (a purge takes the stamp with the row, and its change
  may not have reached this member's feed yet), when this member's feed does not hold the row's latest change
  yet, or when a change of the row after the snapshot's revision has expired (`ChangeFeed.itemDeliverable`) or
  the row's current stamp has. So a row the snapshot read live, whose soft deletion has since expired, is not
  sent either. A cut-through past the snapshot's revision fails every changed row's item. A clock that cannot
  tell fails any item whose row can expire. A fresh snapshot reads current bytes, so none of this rejects it for
  good. Unlike the change check, this one is per row. It reads the row's stamp and the row itself for every item
  of a type with a grace (from `stratum.deleted-at` and the type's map), and the dormant disk tier's cold rows,
  which are not in the map, would fail. The query-handle `Watch<T>` (a snapshot of the handle's matches and no
  changes) checks each item the same way, against the changes after the feed revision read before its scan.
  The change relists are conservative and per type (a soft deletion in one namespace relists every namespace's
  resumes). When the feed ends a subscription, the generated runtime closes that scope's stream: every
  client on that scope sees a clean end of stream, not the reason, and must watch again on its own. A watcher that received a soft deletion before its
  deadline gets no event when it expires: it holds the flagged row until the purge ends its watch (below),
  and the row does not carry its stamp, so the client cannot work out the deadline itself.
- **Purge.** Once a minute each member's `stratum-purge` thread (`StratumHandler`, off the keeper, so a long
  sweep never delays a readiness report) runs `RecordStore.purgeExpired`, which does nothing unless the member
  is the sequencer and in sync. It reads only stamped rows (`stratum.deleted-at`). A soft deletion whose
  deadline (its stamp, the store's time at the row's last flagged write, plus its type's grace) the store's
  time has reached is removed for good, so the rule that purges a row is the one that hides it, never the
  wall clock (D5). A purge hides its row like any hiding answer, so before any purge the sweep holds the
  journal's floor at its latest deadline and publishes it to `stratum.meta` (`holdUpTo`); if it cannot, the
  sweep purges nothing. Then each row is one conditional delete through the write path (`WriteOp.purge`,
  never forwarded), decided under the entry's lock, at the write's own time in ticket order, against the
  revision the sweep read: a row that changed since (an undelete decided before its deadline and applied
  meanwhile) is kept. Only rows in the maps are candidates, and the maps hold only acked writes; behind a
  write whose outcome is unknown the journal refuses every append until the store replays, so no purge is
  decided over it. Like any write, a purge is one journal line, acked by W members before the maps change,
  and the journal already holds a floor at or past its deadline. Every replay applies it and every reign's baseline folds the
  row out, so no member and no later reign has the row again. After a purge the entry is absent: Get,
  ReplaceIfPresent, ReplaceIfUnchanged and Delete answer NOT_FOUND, so there is no undelete, and a PUT or
  InsertIfAbsent creates a new row at a new revision. The purge's change carries the row's deadline, which
  every member's time has reached (the floor published above), so no member's feed hands the row's bytes
  on: a watch that reaches it ends ("watch again") and relists without the row, and a replayed purge resets
  every watch (above). If `stratum.meta` loses that floor before another member's watch reaches the change,
  a member whose clock is behind the deadline may hand the delete on with the row's bytes, as it may still
  show a row hidden before the loss (above). A purge that is not
  acked fails the sweep (logged); the store replays, which decides it, and the next sweep goes on. Each purge
  costs one append and fsync on W members and ends the watches of its type that see its namespace; nothing
  batches them, so rows that expire together relist a watcher up to once per row.
- **The grace is measured from the stamp**, the row's last flagged write, as spec.proto defines
  `deleted_max_age_seconds` (from the delete write's `(spec.store_epoch)`). The largest grace code generation
  accepts still fits in milliseconds; a deadline past the long range saturates at `Long.MAX_VALUE`, which
  no store time reaches, so such a row never expires.

## Tenant deletion

Decision: `decisions/tenant-deletion-2026-10-27.md`. Deleting a tenant deletes all its data: its Stratum goes
with its namespace, and every member's claim (and the disk behind it) must be deleted with it.

## Known gaps (stratum#87)

- **MEMORY writes are per cluster lifetime.** They are not in the log, so a full restart loses them by
  definition.
- **Point-in-time restore** is done by editing the journals by hand.
- **A reign rewrites every baseline.** No incremental catch-up: re-admitting a member, and every membership
  change, rewrites the whole tenant on every member, rebuilds the maps and ends every watch. A present member
  whose disk keeps failing repeats that every 30 s at most (backoff). Baselines are bounded only by the 2 GiB
  strict read.
- **A reign's calls use `write_ack_timeout_ms`.** Installing a large baseline on a peer, or reading a large
  best journal from one, must finish within it, or the reign fails and retries. A separate, size-aware reign
  timeout is future work.
- **A sequencer whose own disk fails cannot write**, even with two healthy members: it does not step down.
  Nor can any member serve a Get, since every Get runs on the sequencer, which serves reads only while in
  sync: Gets answer UNAVAILABLE tenant-wide. Watches and scans on the other members are served between the
  reigns that keep trying to re-base its journal. Replace its pod (or its claim).
- **Reads wait for the reign** (stratum#110 review). When more members are lost at once than a map has
  copies (two with one backup, one with `STRATUM_BACKUP_COUNT=0`), the maps lose the partitions only they
  held, while `stratum.meta` can keep the last applied revision and the replayed mark: a watch would answer a
  snapshot missing rows at a positive revision, which tells a tacplus#1285 receiver to drop them, and a Get
  NOT_FOUND. So every read (scans, watches, Gets) is refused UNAVAILABLE, which the generated watcher
  retries, unless the member knows of no reign pending or under way (`RecordStore.readReign`):
  - its journal holds the baseline of a reign the sequencer completed, and the cluster's members are still
    exactly those that reign started with (`ReplicatedJournal.readReign`; the sequencer sends them with each
    reign-complete call, and a call that names none is refused). This turns false the moment the member
    list changes, before the next reign's promise reaches the member and whatever the membership listeners
    have run, for a member that restarted or joined until a reign re-bases it, and from a reign's promise
    until the store holds its baseline. It takes no lock, so a read never waits for an append's force;
  - on the sequencer, also in sync: once its reign's replay has completed, and until a failed write (the
    keeper's next replay, within a second, restores it).

  Every read takes that reign's epoch before it reads and checks after it reads that reads are still served
  under the same epoch (`RecordStore.requireStillReadable`): a watch's snapshot after its scan, a scan that
  is not a watch's after its last row, a Get after it reads the row. So a loss of partitions during the read
  refuses it, and so does a reign that rebuilt the maps and completed before the read ended (it reopens
  reads under a later epoch: a reign that rebuilds the maps always completes under a higher one). Writes follow
  the same rule: a sequencer whose cluster's members are not its completed reign's refuses a write
  (UNAVAILABLE) and calls for a reign, before its membership listener has run, so an InsertIfAbsent cannot
  be acked over a row a loss took. `ReplicatedJournalTest` holds the window open both ways, with no keeper to
  start a reign: `noMemberServesAReadWhileTheMapsAwaitTheReignThatRebuildsThem` (two crashed, one back on an
  empty claim, so no read quorum) and `withNoBackupTheMembersThatOutliveACrashServeNoReadBeforeTheNextReign`
  (one crashed with no backup: the other two refuse though the peer's journal is still ready). Each then
  serves every row once the reign completes. `aReadThatAWholeReignSpansIsRefused` runs a whole reign inside a
  watch's scan and inside a scan, `aGetWhoseRowIsLostAfterItsCheckIsRefused` crashes a member between a
  Get's check and its read, and `aSequencerWhoseMembersAreNotItsReignsRefusesWritesAndReigns` pins the write
  rule (one JVM cannot hold the listener's lag open, so it records another member set).

  The cost: every membership change, a rolling restart's included, makes every member refuse reads until
  the reign completes, as readiness already reports NOT_SERVING from the reign's promise, and the generated
  watcher's backoff (up to 30 s) can delay a feed's next snapshot after a long refusal. A peer whose
  reign-complete call fails refuses until the sequencer's next call reaches it (it calls again until it does,
  every 30 s at most), as it reports NOT_SERVING; one whose append fails refuses until the reign its status
  probe starts re-bases it.

  Still open, by code reading: the fence rests on Hazelcast changing a member's member list no later than
  the partition table that empties a lost partition; and a member told a reign is complete serves before the
  sequencer's store removes rows the baseline lacks (every baseline row is in the maps by then, but rows
  changed above the old last revision that the journal does not hold are removed after; the reign's reset
  then ends every watch). Where one of these lets an incomplete snapshot through at a positive revision, the
  relist after the reign can come at that same revision, so a receiver that took it keeps it until the next
  write.
- **No group commit**, and the sequencer forces its own line on the write path.
- **The tail grows until the next reign.** A tenant with no membership change keeps one tail; there is no
  periodic checkpoint.
- **No restore drill, no stale-writer test on real storage, no live verification.** Everything here is
  tested in one JVM with three members (`ReplicatedJournalTest`); nothing has run on a cluster.
- **Revisions are store-assigned**, one int64 counter across all record types, not the journal seq.

## Verification

- `.../store/ReplicatedJournalTest.java`: three in-process members, each with its own journal directory: a
  write on every member's disk and acked on two, a multi-row Apply as one line; no reign and no write when
  only one member is durable, a write not applied when in-sync peers fail, then refused before it takes a seq
  (`UNAVAILABLE`); a write the sequencer's own disk refuses not acked though both peers hold it; a
  line on one disk reaching memory only once W members hold it; a line over `max_line_bytes` refused
  before it takes a seq; every journal damaged not starting the tenant empty; the sequencer
  killed mid-stream and restarted, then a full stop; a rolling restart of all three; a full stop and start
  with rows, deletes, an Apply and revisions; two members crashing and the maps rebuilt; an acked write
  surviving the loss of one of the two claims that held it, with the stale member as sequencer; a recreated
  claim not counting toward R; a genesis that reached one disk; a damaged journal moved aside and re-based;
  a torn last line dropped and an unacknowledged complete one decided; a volume of another tenant (or with
  no stamp) refused; promises refusing an older reign's lines and baselines; unsupported N and W refused;
  MEMORY rows not recovered; deletion stamps kept with the row and recovered; a purge in every member's
  journal and in every later reign and full restart; a purged row's bytes never handed to a watch on a member
  whose clock is behind.
- `server/src/test/java/com/github/tacplusdev/stratum/JournalStartupTest.java`: the start refuses without
  `local_journal` before anything else, refuses a relative, empty or missing `disk_dir`, a volume already
  open and a volume of another tenant; `min_durable_copies` defaults to 2 and 0 fails validation.
- `.../store/RecordStoreTest.java`: the write answers, Apply all or nothing, lock order, apply-after-ack,
  replay at start, forwarding, and Watch delivering only acked writes,
  against an in-memory log (`store/InMemoryRedoLog.java`); expiry and purge against a one-member replicated
  journal (purge at the deadline and not before, by the store's time and not the wall clock, across a
  restart, never of a row undeleted before its deadline, never over a write whose outcome is unknown, an
  unacked purge decided by the replay, and never handing a purged row to a watcher).
- `.../store/CompactedRevisionTest.java`: the next revision exceeds every one issued (#82).
- `.../RecordWriteSurfaceE2ETest.java`: the same answers over gRPC through the generated wrapper.

No test runs on a real block volume, across a pod replacement, or on a cluster.
