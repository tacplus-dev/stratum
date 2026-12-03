# The accounting store

Issue: stratum#24. Record shape: tacplus#273 (tacplus docs/USER.md "Accounting"). Decisions: tacplus-dev/roadmap
`decisions/stratum-per-tenant-2026-10-25.md` (the store is in memory; the redo is the durability; no event-bus
ingest), `decisions/skipper-and-admiral-2026-11-01.md` (who reads a tenant's accounting).

## What

Accounting says who called what, and what became of it: one record per accounted call, with the method, the gRPC
code, the typed outcome and reason, the caller's verified subject and the handler's typed metrics, never request
data. A tenant's records are kept in the tenant's own Stratum; the system's in the system Stratum. Each record is:

1. **hot** in memory, in its Hazelcast map, for `Config.accounting_hot_window_seconds` (default an hour);
2. then **indexed**, in an in-memory Lucene index on the store's sequencer, searchable by subject, method,
   outcome, request and time;
3. until `Config.accounting_retention_hours` (default 30 days) after its `timestamp_ms`, when the store
   **deletes** it through the redo, which compacts it away.

Both settings are in the uni-config's Stratum `Config` and apply at once. A retention shorter than the window is
the window: a record is indexed before it is dropped.

## The record

`accountingrecord.AccountingRecord`, declared in `proto/vservices/accountingrecord.proto` (the `accountingrecord`
vservice, registered as field 52 in tacplus-dev/registry). Its fields and their numbers are tacplus's own (the
flat form its accounting sink fills, `cross-test/proto-accounting-sink`), and tacplus checks that every string in
it is an identifier (`(spec.accounting_safe)`).

It is an ordinary record of this store, which gives it the generated record plane:

| | |
|---|---|
| Key | `accounting_id` (the sink mints it, unique per process) |
| Mutability | append-only: `InsertIfAbsentAccountingRecord` and `Apply`, nothing that changes a row |
| Durability | `DURABILITY_LOCAL`: acked once the redo has it on disk |
| Who writes (`s2s_write`) | any service of the tenant (`*`), the write surface stamping `spiffe_id` with the writer's verified identity |
| Who reads (`s2s_read`) | the tenant's Skipper |

The generated query plane (`createAccountingRecordQuery`, `GetAccountingRecord`, ...) sees the hot records only;
`GetAccountingRecord` finds an indexed one too. `StratumAccounting.QueryAccounting` searches both.

## Isolation

A tenant's records never reach another tenant's Stratum, or the system's, by construction: every write is routed
to a tenant by `target_tenant`, and the tenant's instance refuses, before the handler, a call routed to another
tenant and a record whose `namespace` is not in its own (`PERMISSION_DENIED`; tacplus#207, stratum#20). There is
no event bus in the path, so nothing a publisher fills in decides where a record lands.
`AccountingIsolationE2ETest` runs both refusals through the generated wrappers.

## Querying

```protobuf
service StratumAccounting {
  rpc QueryAccounting(QueryAccountingRequest) returns (QueryAccountingResponse);
}
```

Routed by `target_tenant`, behind the same tenant door, and callable by the tenant's Skipper only. The Admiral
reaches a tenant's accounting through its Skipper's channel, never by calling a tenant's Stratum.

Every criterion set must match: `principal_sub` (the caller's verified subject), `method`, `outcome`
(`accounting.RpcOutcome`), `request_id`, and `from_ms <= timestamp_ms < to_ms` (0 leaves an end open). Records
come newest first (`timestamp_ms`, then `accounting_id`), `page_size` at a time (default 100, at most 1000);
`next_page_token` asks for the next page and is empty on the last. A query on a member that is not the
sequencer is forwarded to it, its `trace_id` with it.

## How it is held

- **Writes** take the record write path like any record: appended to the redo and acked at LOCAL before they
  are applied (docs/DURABILITY.md). Batch them with `Apply`: one append per batch.
- **The sweep** (`AccountingTier`, a thread per member, every tenth of the window between 1 s and a minute)
  runs on the sequencer:
  - it moves every hot record older than the window out of its map into the index, entry locks held, the index
    taking it before the map lets it go (`RecordStore.moveToTier`). Nothing is written: the record is
    unchanged and still in the redo, and the store still finds it for a write's condition
    (`InsertIfAbsent` of an indexed id is `ALREADY_EXISTS`) and a point read;
  - it deletes every record past its retention, 500 to a redo append (`RecordStore.expire`).
- **The index** is the sequencer's alone, as the write path is. Every replay rebuilds it from the whole log: the
  live records that are not hot are the index's. So a member that becomes the sequencer holds every indexed
  record before it answers a query (until then QueryAccounting is `UNAVAILABLE`), and a member that stops being
  it drops its index. A full restart replays it back from the redo.
- **Memory:** the whole retention period is resident: hot records in Hazelcast, indexed ones in the sequencer's
  Lucene index. Size the tenant's Stratum for its accounting volume.

## Accounting never accounts for itself

Storing accounting emits no accounting (tacplus#273's recursion rule): the write surface and QueryAccounting are
S2S calls, which tacplus never accounts, and Stratum declares no accounting topic, so its generated chassis has
no accounting publisher.

## Writing to it

tacplus's accounting sink writes each service's records to its own tenant's Stratum through the write surface
(the other half of this issue, in tacplus). Until it does, nothing fills the store.
