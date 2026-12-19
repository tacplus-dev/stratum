# Stratum durability contract

Decision: tacplus-dev/roadmap `decisions/stratum-per-tenant-2026-10-25.md`. Issue: stratum#2.

## What is durable, and where

**The redo service is durability. Memory is availability.**

- A tenant's Stratum holds its rows in memory only: one Hazelcast `IMap` per record type, each
  entry's revision in `stratum.revisions`, and the store's place in the log in `stratum.meta`
  (`server/src/main/java/com/github/tacplusdev/stratum/store/RecordStore.java`). Nothing is written to
  disk. There are no volumes, no member roles, no checkpoint, no disk index and no idle eviction.
- Every write that is owed LOCAL or REMOTE is appended to the redo service and acked there **before**
  it is applied in memory. The log is the database: every start rebuilds memory from it.
- The redo service is a `/system` service. Stratum reaches it through the generated client for
  `redolog.Redo`, as a tenant to `/system` call routed by no field: S2S never crosses tenants
  (`store/GrpcRedoLog.java`, tacplus-dev/tacplus#258). The tenant a write belongs to is never a request
  field: the redo reads it off Stratum's identity, and keeps one log per tenant. The contract is
  `sys/redo.proto` (generated into `model/target/generated-sources/model/proto/sys/redo.proto`).
- The redo log is one sequence per tenant. An append is refused unless its seq is exactly one more than
  the last seq the log holds. Replay is therefore exact.

## Durability levels

Declared per record type in the proto, as `(spec.record).durability`. Unset is LOCAL.

| Level | Acked when | Survives |
|---|---|---|
| `DURABILITY_MEMORY` | applied in memory on the members; **not appended** | a member loss (with backups); not a full restart |
| `DURABILITY_LOCAL` (default) | the local redo has it on disk (a regional disk, replicated across two zones) | a full restart, a zone loss |
| `DURABILITY_REMOTE` | the local redo and the second site have it | a region loss |

- A write may ask for a higher level than its type declares, never a lower one. Asking lower is not an
  error; the type's level wins.
- An `Apply` over several entries is owed the highest level of its types and of what it asked for. It is
  one append, kept by the log all or nothing.
- The log is a prefix: waiting for REMOTE on one write makes every earlier write remote too.
- The answer carries the level the write was acked at (`RecordWriteResult.durability`).
- **REMOTE today:** the redo's second-site step (redo#1 step 2, waiting on tacplus-dev/tacplus#204) has
  not landed. Until it does the redo refuses a REMOTE append with FAILED_PRECONDITION, and Stratum passes
  that code through to the caller. Nothing is applied.

## The write path

All writes (`Put`, `InsertIfAbsent`, `ReplaceIfUnchanged`, `Delete`, and `Apply` of several) run on one
member, the **sequencer**: the oldest member of the Hazelcast cluster. Another member forwards the write
to it (`RecordStore.SequencerCall`, executor `stratum.sequencer`). The log has one writer, so the entry
locks are plain JVM locks in the sequencer (`store/EntryLocks.java`).

1. **Locks.** Take the lock of every entry the operation touches, including entries that do not exist
   yet, in the canonical order (record type full name, then key; `store/EntryId.java`). Every operation
   uses that order, so two operations over the same entries queue rather than deadlock. Each entry
   may appear once per operation.
2. **Conditions.** Check every op against the stored rows. One failure refuses the whole operation and
   nothing is written.
3. **Append.** Assign the revisions and the next seq, and append the operation to the redo at the level
   it is owed. A MEMORY operation is not appended and takes no seq, unless its revisions pass the
   revision floor (below): then the floor alone is appended, at LOCAL, and the write waits for that ack.
4. **Ack.** Wait for the redo's ack at that level, up to `write_ack_timeout_ms` (default 10000).
5. **Apply.** Write the maps. Operations are applied in the order they took their seq (a ticket per
   operation), so revisions are applied in increasing order.
6. **Publish.** Publish the applied changes to the change feed.
7. **Answer.** Return the revision and the acked level per op.

Nothing can read or watch a write before its ack, because nothing is in the maps or the feed before it.

### The answers

| Answer | When |
|---|---|
| `ALREADY_EXISTS` | `InsertIfAbsent` on a present entry |
| `ABORTED` | `ReplaceIfUnchanged` on an entry whose revision (or stored row) is not the expected one |
| `NOT_FOUND` | `ReplaceIfUnchanged` or `Delete` on an absent entry, or on one held to another namespace |
| `PERMISSION_DENIED` | `Put` over an entry held to another namespace |
| `INVALID_ARGUMENT` | an empty operation, or one naming an entry twice |
| `FAILED_PRECONDITION` | a REMOTE write the redo refuses (see above) |
| `UNAVAILABLE` | the redo did not ack in time, refused, or is unreachable; the store has not replayed yet; the sequencer did not answer a forwarded call |

**UNAVAILABLE after an append means the outcome is unknown.** The append may be in the log. It is not
applied now, but if it is in the log it is applied at the next replay. So a retry can see its own earlier
attempt: a retried `InsertIfAbsent` can answer `ALREADY_EXISTS`, and a retried `ReplaceIfUnchanged`
can answer `ABORTED`. A caller that retries should read the entry back when that matters.

### While the redo is unreachable

Writes owed LOCAL or REMOTE are refused (UNAVAILABLE). After a failed ack the sequencer drops its append
stream and marks itself out of sync; it does not write again until it has replayed. The keeper thread in
`StratumHandler` retries the replay with backoff (1 s, doubling to 30 s). A replay that receives no entry for
60 s (`GrpcRedoLog.REPLAY_IDLE_TIMEOUT`, reset by every entry, not a total deadline) is cancelled and fails
UNAVAILABLE, so a stalled redo stream never holds the store's write gate: the keeper retries it (#81).
Reads of what is already in memory keep working. MEMORY writes are refused too while the sequencer is out of sync.

## Start: replay

Every start replays the tenant from the redo (`RecordStore.catchUp`): first the compacted snapshot (one
PUT per live entry), then the tail behind it in seq order. A full restart, a start on another cluster
and a restore after a region loss are the same operation. Restore is to the latest state.

Until the first replay finishes, reads and writes answer UNAVAILABLE (`RecordStore.readable()`, checked
by every generated read, write and watch). The flag lives in `stratum.meta`, so it is raised once per
cluster lifetime and not lowered by a later takeover.

Each entry's revision is restored from the log, and the next revision continues past the highest seen,
which includes the log's **revision floor** (#82). Compaction keeps only live entries, so it can fold away
the highest revision ever issued (a deleted entry's), and a MEMORY write's revision is never in the log at
all. The floor is one more entry, `stratum/revision-floor` (a name no proto message can have, so no build
holds it as a record type and a replay only reads its revision), that is never deleted, so compaction
always keeps its latest PUT. The sequencer never answers a revision above the floor it has appended: a
write whose revisions pass it carries a new floor, 1024 past them (`REVISION_FLOOR_STEP`), in its own
append, so the floor is acked with the write, and few appends carry it. A replay resumes above the floor,
so a restart skips at most that many revisions; revisions only ever had to increase.

### Sequencer takeover

When the sequencer leaves, the next oldest member becomes the sequencer. It does not know the log's tail,
so it replays before it writes, and it applies **only seq > applied** (`applied_seq` in `stratum.meta`,
which survives in memory with the backups). A write the old sequencer appended but never applied is
therefore applied now, not lost. Writes in the meantime answer UNAVAILABLE; the caller retries.

If the redo's snapshot already folds in seqs past `applied` (the store fell behind compaction), the
snapshot replaces the maps: any entry it does not carry is removed. Every open watch is then ended, on
every member, so watchers start again from a snapshot.

A cluster merge can make another member the oldest. The member that stops being the sequencer marks
itself out of sync, and replays if it ever becomes the sequencer again.

### Two sequencers

A split brain gives each half its own oldest member, and so two sequencers. The redo's strict seq is the
fence: an append succeeds only if it follows the log's last seq exactly. The half that appends second is
refused, replays (taking in the other half's writes), and checks conditions again against the whole log.
So the log stays one sequence and no condition is decided against a state the log has moved past. Reads
in either half can be stale while the split lasts.

## Members, zones, footprint

- Every member is the same: it holds partitions (primaries and backups) of every record map and answers
  queries over them (`hazelcast/StratumMapConfig.java`). A query (`List`, `Count`) is a scatter-gather
  across the members. A point `Get` is read on the sequencer with the entry locked, so it sees a write
  as soon as the write is answered.
- `STRATUM_BACKUP_COUNT` (default 1) synchronous backups per map. Backups are memory, for availability.
- `STRATUM_ZONE` (set by the operator from the node's `topology.kubernetes.io/zone`) makes backups
  zone-aware: a partition's backup is never in its primary's zone, so a zone loss costs no row while
  another zone holds a member. Unset, backups are not zone-aware.
- No eviction. Each tenant's whole dataset stays resident, and the memory request is sized for it
  (`hazelcast_memory_mb`).
- **A single member is allowed.** It trades availability, not durability: a restart is downtime until
  the replay finishes, and nothing acked at LOCAL or REMOTE is lost. MEMORY writes are lost on any full
  restart, whatever the member count.
- Members are found through the tenant's own `StratumTenantConfig.seed_members` (#26), a tenant-scope
  config slice that kernel holds in `ConfigState.tenant_configs` and serves to each instance pinned to
  its own tenant, keyed by the tenant's namespace (`/tenants/<name>`, kernel#34): the member takes the
  one entry delivered, never looking it up by its tid, and refuses more than one (#50); the operator derives each tenant's list from the deployment's rendering (operator#2)
  and delivers it as that slice, never in the deployment-wide `Config`, which every tenant's Stratum
  shares. The join is TCP/IP to those members only, never multicast. A member whose tenant has no seed
  members, or whose list does not name it, refuses to start; a single member or a dev run sets
  `127.0.0.1`. A changed list applies at the next start.
- Member traffic never crosses the network as Hazelcast's own (#17). Hazelcast binds to loopback only
  (`grpcconfig.member_port.target_address`) behind the generated member port (tacplus#212): server TLS
  with the instance's auto-TLS certificate, then a kernel token for audience `member:stratum` in each
  direction, refreshed in-band. A port admits only a Stratum member of this same tenant, forwards nothing
  before a valid token and has no plaintext fallback; outbound, a member refuses a port whose certificate
  is not this tenant's Stratum. Each member is known everywhere by the loopback alias `127.0.2.<i+1>`
  of its place `i` in `seed_members`, forwarded on every other member to its member port
  (`MemberNetwork`).
- The cluster name is `stratum-<tid>`, the tid taken from the instance's own SPIFFE identity
  (`/tenants/<tid>/services/stratum`), never from config. Two tenants' members that reach each other's
  port never form one cluster (#18): a second guard behind the member port.

## Watch

`Watch<T>Changes` exists on every record type (`ChangeFeed.java`, and the watch method emitted by
`RecordMapImplGenerator.writeSurface`).

- **Only applied writes.** The feed is fed with what the sequencer applied, which is only what the redo
  acked at the level owed. A refused write is never delivered.
- **Revision order.** The sequencer publishes each applied operation once, in commit order, on a
  Hazelcast reliable topic (`stratum.changes`); every member delivers it to its own watchers.
- **Snapshot, then changes.** A watch from 0 sends the rows in memory, then the changes after the feed
  revision read before the scan. A change made during the scan can appear both in the snapshot and as a
  change; applying it again is a no-op.
- **Resume.** Each member keeps the last 4096 changes per record type (`ChangeFeed.HISTORY`). A watch
  resuming from a revision inside that history gets every change after it. One older than that is
  answered `OUT_OF_RANGE`, and the caller re-watches from 0.
- **Watches end** (UNAVAILABLE, "watch again") when a member misses changes on the topic (a gap in the
  topic's sequence; the ring buffer holds 65536 operations), when the store is rebuilt from a snapshot
  (above), and when the store shuts down. The member's history is cleared at the same time.
- A watch is held to the caller's namespace; a fleet-wide (`/system`) caller sees every namespace.

## Soft-deletion expiry (built, not enabled)

stratum#89, decision D5 (a hidden row never comes back). Only the local journal stamps deletions, and no
generated record type passes a grace yet, so nothing expires in a deployment today.

- **The stamp.** The first flagged write of a row records the store's time in `RedoChange.deleted_at_ms`.
  A row's deadline is that stamp plus its type's grace. A row with no stamp (written before stamping
  existed) never expires.
- **The store's time** is `max(floor, now)`, with a forward jump of `now` bounded (below), and reading it
  raises the floor. The journal holds the floor as a `stratum/clock-floor` entry. It rides on every local
  append when the time has advanced, and before any answer that hides a row it is appended alone unless the
  journal already holds a floor at or past that row's deadline, so after a restart the store's time starts
  at least where every hiding decision was taken. A clock stepped back, or a restart with the wall clock
  behind a deadline, shows nothing again. Compaction cannot lose the entry today: only the local journal
  carries it, and the local journal neither compacts nor retires segments (the remote redo, which compacts,
  never receives it). A replay reads it from snapshot entries as well as the tail, so a compaction added
  later keeps it as long as it keeps the entry's latest PUT whole, with the `deleted_at_ms` that carries the
  floor; that compaction must add a test for it. A new
  journal has no floor, so its first reading is believed: a volume created while the clock is far ahead
  keeps its store time there until real time reaches it (deletions expire late meanwhile), and the only
  remedy is editing the journal. A journal written before this change has no floor entry either (no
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
  deadline. One page is one pinned index reader at one store time. A later page pins a new reader at a later
  time, so a row that expires between pages is left out of the later pages, while a row already returned is
  not taken back, and the total can shrink. A query handle keeps only its filter and namespace, never rows.
  A page applies its filter first and decides expiry only for rows the filter admits, so a row outside the
  query never refuses or delays it. A page that hides a row waits for the journal's floor unless the floor
  is already acked past the deadline (then it waits for nothing), so the first page after a row expires
  pays one append and fsync.
  `RecordStore.revision()` and a cached map entry still hold an expired row; nothing in production reads
  them to answer a client.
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
  it. When the floor cannot be appended or waited for (this member is not the sequencer or is out of
  sync, the drain was interrupted while it waited, the caller holds the store's gate, or the store is
  shutting down), the watch ends with a message that says nothing about expiry. The wait is outside the
  feed's lock, so no delivery waits on the journal; a drain that needs a floor waits for it, and those
  appends queue on the store's one `stratum-feed-hold` thread, never on the drain: the watch runtime
  interrupts a drain when its last watcher leaves, and an interrupt during the local journal's write or
  force would close its channel. A resume across any change that can expire, expired yet or not, is
  refused OUT_OF_RANGE and relists, since the row may expire before the watch runtime hands the change
  on; a change that can expire and has left the history (an overflow, a reset, a cut) counts too. That
  check runs before the feed subscription exists, so the subscription checks the resume cursor again and
  ends with OUT_OF_RANGE if the history has since dropped changes after it. The generated runtime shares
  one subscription per scope, so only the cursor of the watch that creates it is checked there; a watch
  that joins an existing scope relies on the runtime's own relist when its cursor is older than the
  oldest change it buffers. A live watch normally takes a change as it is committed, so the feed's check
  mostly catches changes taken late, as after a replay. A replayed delete of a soft-deleted row, whose
  stamp the maps do not hold, resets every watch.
  These relists are conservative and per type (a soft deletion in one namespace relists every namespace's
  resumes). When the feed ends a subscription, the generated runtime closes that scope's stream: every
  client on that scope sees a clean end of stream, not the reason, and must watch again on its own. A watcher that received a soft deletion before its
  deadline gets no event when it expires: it holds the flagged row until purge's delete, and the row does
  not carry its stamp, so the client cannot work out the deadline itself.
- **Not yet:**
  - The generated watch runtime (`CollectionRuntime.Ring`) buffers changes and hands them to lagging and
    resuming watchers without checking them again. A change already in that buffer when its row expires can
    still be delivered. Closing that needs a tacplus change in every language: a validity check right before
    each delivery, and a relist signal: tacplus-dev/tacplus#1303.
  - Purge (below). Expiry is enabled only together with purge and the runtime check above.

## Tenant deletion

Decision: `decisions/tenant-deletion-2026-10-27.md`. Deleting a tenant deletes all its data. Its
Stratum, and so its in-memory rows, go with its namespace (`tac-<deployment>-<tid>`), and the redo
service deletes its log at both sites (redo#1). Stratum itself does nothing on deletion: it holds nothing
that outlives its pods.

## Known gaps

- **Soft-deleted rows are not purged.** A row with `(spec.deleted_flag)` set stays in memory, and in the
  redo's snapshot, until someone deletes it. The daily checkpoint used to purge such rows after
  `deleted_max_age`; it was removed with the rest of the disk path and nothing replaces it yet. Queries
  still exclude flagged rows unless `include_deleted` is set. Expiry hides such a row once its grace has
  passed (above), but a purge still has to remove it: a sweep on the sequencer that issues a delete through
  the write path, conditional on the row's revision and flag still being the expired ones. It has to be an
  internal op, since a client's Delete of an expired row answers NOT_FOUND, and its watch delete must not
  carry the row's bytes.
- **Revisions are store-assigned**, one int64 counter across all record types, not the redo seq. A MEMORY
  write takes a revision but no seq, and one operation takes one seq but a revision per op. The revision
  is kept in the log (`RedoChange.revision`) so a replay restores it exactly; the counter's high-water
  mark is kept there too, as the revision floor (above), since the redo's snapshot header carries only a
  seq (PROPOSALS.md).
- **MEMORY writes are per cluster lifetime.** They are not in the log, so a full restart loses them by
  definition.
- **Point-in-time restore** is done by editing the redo log by hand.
- **REMOTE** is refused until redo#1 step 2 lands (above).

## Verification

- `server/src/test/java/com/github/tacplusdev/stratum/store/RecordStoreTest.java`: the write answers,
  Apply all or nothing, lock order (canonical, UTF-8 byte order) and no deadlock between opposed
  multi-entry writes, apply-after-ack, a write whose ack never comes (refused, applied only by the next
  replay), refusal while the redo is unreachable, REMOTE refused, reads refused until the replay, replay
  of snapshot and tail at start, a full restart, forwarding to the sequencer, a takeover that applies its
  predecessor's tail, and Watch delivering only acked writes on the sequencer and on another member.
- `.../store/CompactedRevisionTest.java`: after a compaction folded the highest revision away, and after
  a full restart lost MEMORY writes, the next revision still exceeds every one issued (#82).
- `.../store/EntryLocksTest.java`: lock order and map locks excluding their entries.
- `.../RecordWriteSurfaceE2ETest.java`: the same answers over gRPC through the generated wrapper, Get's
  revision, Apply, and `Watch<T>Changes` (snapshot, then only acked writes).

The redo service is an in-memory log with the redo's rules (`store/InMemoryRedoLog.java`); no test runs
against a deployed redo.
