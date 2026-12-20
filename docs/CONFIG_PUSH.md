# Pushed tenant config slices

Issue: stratum#62 (parent tacplus-dev/kernel#70). Contract: tacplus#927 and tacplus#1256, tacplus docs/USER.md "Per-Tenant
Config Pushed to Its Owner" and docs/API.md "Pushed Tenant Config Slices". Decision: tacplus-dev/roadmap
`decisions/skipper-and-admiral-2026-11-01.md`, addendum 2026-11-19.

## What

A tenant's settings that a `/system` service holds in memory only live in the tenant's own Stratum, and
Stratum pushes them to that service. The first is the kernel's: a tenant's sign-in settings
(`credentials.KernelTenantSettings`). The kernel refuses every sign-in into a tenant it holds no settings for,
so until a tenant's Stratum has pushed them, no one can sign in to that tenant.

Stratum declares it in `proto/services/stratum.proto`:

```protobuf
option (spec.record_store) = {
  no_bus_ingest: true, config_push: true,
  config_push_writers: {c2s_service: "stratum.SliceWriter"}
};
```

## Writing the kernel's slice

A tenant admin or tenant-side test client writes the kernel's settings through the tenant API,
`stratum.SliceWriter`. Set `target_tenant` to the instance's tenant ID. Create and Update take one
`configpush.TenantSliceRecord` in `item`.

| Field | Value |
|---|---|
| `slice_field` | `1`, the kernel's registered `tenant_slice_field` (tacplus-dev/registry) |
| `value` | a `credentials.KernelTenantSettings`, protobuf binary encoded (at most 4 MB) |

| RPC | Required grant | Effect |
|---|---|---|
| `CreateTenantSliceRecord` | `STRATUM_SLICE_WRITER_CREATE_TENANT_SLICE_RECORD` | Inserts the slice. Returns `ALREADY_EXISTS` if present. |
| `GetTenantSliceRecord` | `STRATUM_SLICE_WRITER_GET_TENANT_SLICE_RECORD` | Returns the slice by `slice_field` and its revision. Returns `NOT_FOUND` if absent. |
| `UpdateTenantSliceRecord` | `STRATUM_SLICE_WRITER_UPDATE_TENANT_SLICE_RECORD` | Replaces the entire slice at `expected_revision`. Returns `NOT_FOUND` if absent, `ABORTED` if the stored revision differs. |
| `DeleteTenantSliceRecord` | `STRATUM_SLICE_WRITER_DELETE_TENANT_SLICE_RECORD` | Removes the slice by `slice_field` at `expected_revision`. Returns `NOT_FOUND` if absent, `ABORTED` if the stored revision differs. |

Update and Delete require `expected_revision`, the revision the caller last read (from
`GetTenantSliceRecord` or a write's answer): one missing or not above 0 is `INVALID_ARGUMENT` before
Stratum runs. A stale one is `ABORTED` and writes nothing; read again and retry. There is no field mask: the
slice is opaque bytes, replaced whole (tacplus#1275).

Each successful write returns the store-assigned positive revision and the acknowledged durability.
`DURABILITY_LOCAL` is the default and the minimum; an undefined level is `INVALID_ARGUMENT`. The S2S record plane retains reads and
`WatchTenantSliceRecordChanges`. Its `Apply` reserves the former slice mutation cases.

Stratum never decodes `value`. The kernel does, and validates it: a value that does not decode as
`KernelTenantSettings`, or fails its generated validation, ends the push stream `INVALID_ARGUMENT` and the
kernel applies nothing of it, so the tenant's settings stay as they were (or absent) until a valid value is
written. Write only a value the kernel accepts.

The other owners the registry gives a `tenant_slice_field` (today `opa`, 2, and `oauth`, 3, which Stratum's
build learns from its dependencies' registries) take their slices from the kernel's TenantConfig, not by
push: an entry written for their field is pushed, and refused by them. Stratum's own field (4) has no owner
here. Write field 1 only.

### Who may write it today

The caller must be in the instance's own tenant and hold the exact grant for the requested RPC.
Neither `STRATUM_ANY` nor `STRATUM_WRITE_ANY` grants a slice write. Other tenants, parent namespaces
and `/system` callers are refused even with the exact grant. Stratum declares no `auth_actors`, so
only direct callers are admitted. The fleet pipeline never seeds tenant settings.

## How it reaches the kernel

Stratum serves the record and tacplus generates the feed and publisher.

- Stratum appends each write to the tenant's journal and waits for it to be forced at the requested
  durability before applying it (docs/DURABILITY.md). It replays the tenant’s writes on restart.
- Stratum's codegen discovers `TenantSliceRecord` in `sys/configpush.proto` through the store's
  `config_push` declaration. It generates the S2S reads and watch over the same table that SliceWriter updates.
- The generated ServiceManager holds a `ConfigPushPublisher` whose owners are every service the registry gives
  a `tenant_slice_field`, and a `ConfigPushFeed` that watches `WatchTenantSliceRecordChanges` with no caller,
  routed to the instance's own tid. Each entry of the watch's snapshot is pushed at the snapshot's revision,
  which is at least the entry's own (also on a member that replayed the entry or joined after it was
  written); then each acked write at its revision, and a delete as `absent`. The snapshot's revision is also
  at least the store's last applied revision, so after the last slice is deleted every member's empty
  snapshot is at a positive revision, also after a full restart, and the feed removes each registered slice
  it does not hold (tacplus#1277). When the store ends the watch (a reign, a gap, shutdown) the feed watches
  again on the reconnect schedule without waiting for a write. While a reign is pending or under way the
  member refuses the watch (UNAVAILABLE) and the feed retries, so it does not push a snapshot that is missing
  slices a loss of partitions took from the maps (docs/DURABILITY.md, Reads wait for the reign, for what is
  still open).
- The publisher holds one `configpush.ConfigPush/Push` stream to each owner it holds a slice for, on a
  connection to the owner's label with a token for that owner. A stream opens with a snapshot; after any end
  (a break, the owner's restart, a refusal) it reopens on the reconnect schedule (0.5s doubling to 30s,
  jittered) and sends the snapshot again. The kernel admits only
  `spiffe://<td>/tenants/<tid>/services/stratum` for a tenant in its registry, and keeps only a version above
  the one it holds.
- Every member of the tenant's Stratum runs the feed and pushes the same versions: the kernel keeps the first
  and acks the rest `STALE`.

`TenantSliceRecordPushTest` runs the generated feed and publisher over the generated plane against a fake
kernel `ConfigPush`; tacplus's `cross-test/config-push` covers the wire.

## Deploying

A Stratum on this build with no kernel serving `ConfigPush` yet retries on the reconnect schedule, which is
harmless. A kernel on tacplus-dev/kernel#70 with no Stratum pushing refuses every sign-in into the tenant, as
intended, so the two deploy together.
