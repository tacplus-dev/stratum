# Pushed tenant config slices

Issue: stratum#62 (parent tacplus-dev/kernel#70). Contract: tacplus#927, tacplus docs/USER.md "Per-Tenant
Config Pushed to Its Owner" and docs/API.md "Pushed Tenant Config Slices". Decision: tacplus-dev/roadmap
`decisions/skipper-and-admiral-2026-11-01.md`, addendum 2026-11-19.

## What

A tenant's settings that a `/system` service holds in memory only live in the tenant's own Stratum, and
Stratum pushes them to that service. The first is the kernel's: a tenant's sign-in settings
(`credentials.KernelTenantSettings`). The kernel refuses every sign-in into a tenant it holds no settings for,
so until a tenant's Stratum has pushed them, no one can sign in to that tenant.

Stratum declares it in `proto/services/stratum.proto`:

```protobuf
option (spec.record_store) = {no_bus_ingest: true, config_push: true};
```

## Writing the kernel's slice

A tenant's services (Skipper, and the kernel's own per-field writes, tacplus-dev/kernel#35) write the
kernel's slice as one entry of the sys record `configpush.TenantSliceRecord`:

| Field | Value |
|---|---|
| `slice_field` | `1`, the kernel's registered `tenant_slice_field` (tacplus-dev/registry) |
| `value` | a `credentials.KernelTenantSettings`, protobuf binary encoded (at most 4 MB) |

through Stratum's record plane, `query.RecordMap` (its S2S half), routed to the tenant by `target_tenant`:
`PutTenantSliceRecord`, `InsertIfAbsentTenantSliceRecord`, `ReplaceIfUnchangedTenantSliceRecord` (for a
read-modify-write of one field of the settings, against the revision `GetTenantSliceRecord` returned),
`DeleteTenantSliceRecord`, or an `Apply` of several. The entry is keyed by `slice_field` alone: the record has
no namespace field, because a tenant's Stratum holds one tenant and the record plane's tenant door already
refuses a call routed to another one (tacplus#207).

Stratum never decodes `value`. The kernel does, and validates it: a value that does not decode as
`KernelTenantSettings`, or fails its generated validation, ends the push stream `INVALID_ARGUMENT` and the
kernel applies nothing of it, so the tenant's settings stay as they were (or absent) until a valid value is
written. Write only a value the kernel accepts.

The other owners the registry gives a `tenant_slice_field` (today `opa`, 2, and `oauth`, 3, which Stratum's
build learns from its dependencies' registries) take their slices from the kernel's TenantConfig, not by
push: an entry written for their field is pushed, and refused by them. Stratum's own field (4) has no owner
here. Write field 1 only.

### Who may write it today

The record is carried on the S2S half of the `query` trait, with the trait's audience, `auth_services` in
`proto/vservices/query.proto`. That list is `["stratum"]` today, a closed door: no other service may call the
S2S half yet, so neither Skipper nor the kernel's per-field writer can write the slice until it names them.
Opening it opens the S2S half of the whole record plane to them, every record type, which is a decision of its
own (PROPOSALS.md).

## How it reaches the kernel

All of it is generated (tacplus 2.8); Stratum's own code only serves the record:

- The record is written like any other: appended to the redo service and acked there at `DURABILITY_LOCAL`
  before it is applied (docs/DURABILITY.md), so it survives a restart and is replayed at every start.
- Stratum's codegen (`codegen/`, `RecordDiscovery.tenantSliceRecord`) serves the record on the plane's S2S
  half: it is no `(spec.record)`, so it is found by the store's `config_push` declaration and read from
  `sys/configpush.proto`; it has no C2S half.
- The generated ServiceManager holds a `ConfigPushPublisher` whose owners are every service the registry gives
  a `tenant_slice_field`, and a `ConfigPushFeed` that watches `WatchTenantSliceRecordChanges` with no caller,
  routed to the instance's own tid. Each entry of the watch's snapshot is pushed at the snapshot's revision,
  which is at least the entry's own (also on a member that replayed the entry or joined after it was
  written); then each acked write at its revision, and a delete as `absent`.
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
