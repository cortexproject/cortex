---
title: "Unified Tenant Lifecycle Management"
linkTitle: "Unified Tenant Lifecycle Management"
weight: 1
slug: unified-tenant-lifecycle-management
---

- Author: Chinmay Venkat
- Date: December 2026
- Status: Proposed

## Overview

Cortex currently fragments tenant lifecycle management across independent subsystems:

- **Discovery & inventory** are computed internally by `pkg/util/users.Scanner` (`active`, `deleting`, `deleted`) and persisted in `user-index.json.gz` separately per storage bucket (Blocks, Ruler, Alertmanager), with no API exposing tenant state.
- **Traffic gating** (`enabled_tenants` / `disabled_tenants` via `users.AllowedTenants`) is static at process startup and only exists on Compactor, Store Gateway, and Alertmanager—forcing operators to rely on external auth proxies to block writes/queries on Distributors, Ingesters, Queriers, and Rulers.
- **Offboarding / deletion** via `Purger` (`POST /purger/delete_tenant` and `GET /purger/delete_tenant_status`) only deletes Blocks Storage data. Deleting Ruler rule groups, Alertmanager configs/state, and per-tenant runtime overrides requires separate, uncoordinated API calls.

This proposal unifies these capabilities into a single, end-to-end **Tenant Lifecycle Management** model (`active` → `suspended` → `deleting` → `deleted`), completing the unimplemented cross-component vision of [tenant-deletion.md](./tenant-deletion.md) while adding a tenant inventory API and dynamic suspension via `runtime_config`.

## Problem

### 1. Incomplete, Uncoordinated Tenant Deletion

Although the accepted [tenant-deletion.md](./tenant-deletion.md) proposal designed deletion markers across Blocks, Ruler, and Alertmanager buckets, `pkg/purger/tenant_deletion_api.go` (`TenantDeletionAPI`) only initializes a `BlocksStorage` bucket client and writes `__markers__/<tenant>/tenant-deletion-mark.json` in the blocks bucket.

To fully offboard a tenant today, an operator must separately call:
1. `POST /purger/delete_tenant` (Blocks Storage async deletion)
2. `POST /ruler/delete_tenant_config` (`Ruler.DeleteTenantConfiguration`, calling `RuleStore.DeleteNamespace(ctx, userID, "")`)
3. `POST /multitenant_alertmanager/delete_tenant_config` (`MultitenantAlertmanager.DeleteUserConfig`, calling `AlertStore.DeleteAlertConfig(ctx, userID)`)
4. `DELETE /api/v1/user-overrides` (`overrides.API.DeleteOverrides`)

`GET /purger/delete_tenant_status` only checks whether ULID block prefixes remain in Blocks Storage (`isBlocksForUserDeleted`), giving operators no unified visibility into whether Ruler rules, Alertmanager configs/state, or runtime overrides have been cleaned up.

### 2. No Tenant Inventory or State Visibility API

`pkg/util/users/scanner.go` already tracks three lifecycle states—`active`, `deleting`, and `deleted`—and `pkg/util/users/index.go` (`UserIndex`) stores them in `user-index.json.gz` for Blocks Storage, `BucketRuleStore`, and `BucketAlertStore`. However, there is no admin HTTP endpoint to query this inventory across components.

### 3. No Dynamic Suspend / Disable Mechanism Inside Cortex

[tenant-deletion.md](./tenant-deletion.md) explicitly assumed an external authorization proxy would block writes and queries before calling `/purger/delete_tenant`. Inside Cortex:
- `users.AllowedTenants` (`-compactor.enabled-tenants`/`disabled-tenants`, `-store-gateway.enabled-tenants`/`disabled-tenants`, `-alertmanager.enabled-tenants`/`disabled-tenants`) is static and cannot be updated without restarting pods.
- Distributor, Ingester, Query Frontend, Querier, and Ruler do not support `enabled_tenants`/`disabled_tenants` at all.
- If samples continue arriving after `POST /purger/delete_tenant` is called, Ingesters open new TSDB heads and eventually ship new blocks (though `Ingester` checks `users.TenantDeletionMarkExists` during shipping, in-memory data and queries remain active until external blocking stops them).

### 4. Non-Atomic Runtime Config Mutations

In `pkg/overrides/api.go`, `setOverridesToBucket` and `deleteOverridesFromBucket` perform a plain `Get` → decode → mutate → `Upload` on the shared `runtime_config` file in object storage. Concurrent offboarding or override updates for different tenants can overwrite each other without optimistic concurrency control.

## Goals

- Provide a **read-only Tenant Inventory API** exposing per-tenant lifecycle state (`active`, `suspended`, `deleting`, `deleted`) across Blocks, Ruler, Alertmanager, and Overrides.
- Provide **dynamic per-tenant traffic suspension** (write and/or read path) propagated via Cortex's existing `runtime_config` / `validation.Limits` reload loop, without pod restarts or mandatory external proxy changes.
- Extend **Purger** (`POST /purger/delete_tenant`, `GET /purger/delete_tenant_status`) to coordinate offboarding across **Blocks Storage, Ruler, Alertmanager, and Overrides**, while preserving full backward compatibility for existing Blocks-only deployments.
- Ensure concurrent lifecycle mutations to `runtime_config` are safe against lost updates.

## Non-Goals

- Replacing external authentication/authorization proxies for tenant identity verification (`X-Scope-OrgID`).
- Immediate synchronous purging of Query Frontend result caches or Store Gateway/Querier metadata/chunk caches (these continue to expire via configured TTLs, consistent with [tenant-deletion.md](./tenant-deletion.md)).
- Supporting cross-component coordination for `RulerStorage` / `AlertmanagerStorage` when configured with per-pod `local` filesystem backends in distributed microservice deployments (in-process `local` mode has no shared store for Purger).

## Proposed Design

### Tenant Lifecycle State Machine

A tenant progresses through four explicit states:

```
                  suspend (runtime_config)
  +----------+  --------------------------->  +-----------+
  |  active  |                                | suspended |
  +----------+  <---------------------------  +-----------+
       |           resume (runtime_config)          |
       |                                            |
       +--------------------+-----------------------+
                            |
                            v  POST /purger/delete_tenant
                      +----------+
                      | deleting |  (deletion mark present; cleanup in progress)
                      +----------+
                            |
                            v  all configured scopes cleaned
                      +---------+
                      | deleted |  (no blocks/rules/alerts/overrides remain)
                      +---------+
```

- **`active`**: Tenant has data/config in at least one store (or active series in ingesters) and is not suspended or marked for deletion.
- **`suspended`**: Tenant is marked suspended via `runtime_config` limits. Ingested writes and/or queries are rejected by Cortex components while existing stored data is preserved intact.
- **`deleting`**: A deletion request has been recorded (`tenant-deletion-mark.json` and component deletion markers/actions). Background cleaners are purging blocks, rule groups, alertmanager config/state, and overrides.
- **`deleted`**: Data/configuration cleanup across enabled scopes has completed and no tenant objects remain (prior to final deletion-mark GC after `TenantCleanupDelay`).

---

### Part 1: Dynamic Tenant Suspension via `validation.Limits`

#### Configuration

Add suspension controls to `validation.Limits` in `pkg/util/validation/limits.go` so every component holding `*validation.Overrides` automatically receives updates on `-runtime-config.reload-period` (default `10s`):

```yaml
# Default (limits:) or per-tenant (overrides: / runtime_config)
limits:
  # Suspends ingestion (Distributor push, Ingester push, Ruler remote-write)
  ingestion_suspended: false
  # Suspends query APIs (Query Frontend, Querier, Store Gateway) and Ruler evaluation
  queries_suspended: false
```

*(Alternatively, a single `tenant_suspended` boolean or `tenant_lifecycle_state: active|suspended` field can imply both `ingestion_suspended` and `queries_suspended`.)*

Using `validation.Limits` avoids introducing a new gossip/ring mechanism or new polling loop because `runtime_config` is already watched by Distributor, Ingester, Query Frontend, Querier, Store Gateway, Ruler, Compactor, and Alertmanager.

#### Per-Component Enforcement

| Component | When `ingestion_suspended: true` | When `queries_suspended: true` |
| --- | --- | --- |
| **Distributor** | Reject `/api/v1/push` and OTLP gRPC `Export` for the tenant with `403 Forbidden` (configurable via `-distributor.suspended-tenant-status-code`, default `403`, or `429`), before ring fan-out. | N/A |
| **Ingester** | Reject `Push` / `PushStream` for the tenant (defense-in-depth if Distributor hasn't reloaded yet). Stop accepting new series creation. | Return `403 Forbidden` / `codes.PermissionDenied` on `Query`, `QueryStream`, `LabelValues`, `LabelNames`, `MetricsForLabelMatchers`. |
| **Query Frontend & Querier** | N/A | Reject PromQL / metadata / exemplar / remote-read requests for the tenant at Query Frontend (before queueing/splitting) and Querier (for direct queries). For federated queries (`MultiResolver` / `RegexResolver`), skip suspended tenants or fail based on `-tenant-federation.allow-partial-data`. |
| **Store Gateway** | N/A | Reject `Series` / `LabelNames` / `LabelValues` gRPC calls for the tenant. |
| **Ruler** | Skip rule-group write-back (`Pusher`) for the tenant. | Pause rule-group evaluation for the tenant (`Manager`) without deleting persisted rule groups. |
| **Alertmanager** | N/A | When both ingestion and queries are suspended (or via explicit `alertmanager_suspended`), stop dispatching notifications and reject config/silence API writes. |
| **Compactor** | **Do not skip**: Compactor (`BlocksCleaner`) must continue cleaning/compacting existing blocks and processing deletion marks for suspended/deleting tenants. | N/A |

Because `runtime_config` reloads every `ReloadPeriod`, suspension takes effect cluster-wide within ~1 reload interval without restarting any service.

---

### Part 2: Tenant Inventory & Lifecycle Admin API

Extend `Purger` (or a dedicated `tenant-lifecycle` / `TenantDeletionAPI` handler registered in `pkg/api/api.go`) with cross-tenant admin endpoints. Because these are operator endpoints, they must be exposed on admin/internal listeners (like `/ingester/all_user_stats` and `/ruler/rule_groups`) and not directly exposed to untrusted tenants.

#### 1. `GET /purger/tenants` (List Tenant Inventory)

Query parameters:
- `store` (optional, CSV or single value: `blocks`, `ruler`, `alertmanager`, `all`; default `all` for configured stores)
- `state` (optional filter: `active`, `suspended`, `deleting`, `deleted`)

Behavior:
- Uses `users.Scanner.ScanUsers(ctx)` on each configured store (`BlocksStorage`, `BucketRuleStore`, `BucketAlertStore`), leveraging `user-index.json.gz` (`UserScanStrategyUserIndex`) when enabled for `O(1)` object reads, and falling back to `list` (`UserScanStrategyList`) otherwise.
- Cross-references `validation.Overrides` (from `runtime_config`) to reclassify `active` tenants with `ingestion_suspended` or `queries_suspended` as `suspended`.

Response format (`200 OK`, `application/json`):

```json
{
  "tenants": [
    {
      "tenant_id": "tenant-a",
      "state": "active",
      "stores": {
        "blocks": "active",
        "ruler": "active",
        "alertmanager": "active",
        "overrides": true
      }
    },
    {
      "tenant_id": "tenant-b",
      "state": "suspended",
      "ingestion_suspended": true,
      "queries_suspended": true,
      "stores": {
        "blocks": "active",
        "ruler": "none",
        "alertmanager": "none",
        "overrides": true
      }
    },
    {
      "tenant_id": "tenant-c",
      "state": "deleting",
      "deletion_time": 1796656000,
      "stores": {
        "blocks": "deleting",
        "ruler": "deleted",
        "alertmanager": "deleting",
        "overrides": false
      }
    }
  ]
}
```

#### 2. `POST /purger/suspend_tenant` and `POST /purger/resume_tenant`

Requires `X-Scope-OrgID` (single tenant ID via `users.TenantID(ctx)`), matching `POST /purger/delete_tenant`.

- `POST /purger/suspend_tenant` (optional JSON body `{"ingestion_suspended": true, "queries_suspended": true}`, defaulting to both `true`):
  - Updates `TenantLimits[userID]` in `runtime_config` via the concurrency-safe runtime-config mutator (see below).
- `POST /purger/resume_tenant`:
  - Clears `ingestion_suspended` and `queries_suspended` for `userID` in `runtime_config`.

Requires `runtime-config` to be backed by an object store (`-runtime-config.backend` != `filesystem` in multi-node deployments), returning `501 Not Implemented` if `runtime-config` is read-only or not configured.

---

### Part 3: Unified Cross-Component Offboarding (`Purger`)

#### Wiring Optional Store Dependencies into `Purger`

In `pkg/cortex/modules.go`, `initTenantDeletionAPI` (`TenantDeletion` module) currently only receives `t.Cfg.BlocksStorage`. Extend `TenantDeletion` / `Purger` configuration with opt-in coordination flags (defaulting to Blocks-only or enabled automatically when the corresponding store config is supplied):

- `-purger.delete-ruler-config` (default `false` initially for backward compatibility, or `true` in a future minor release when `RulerStorage` is configured)
- `-purger.delete-alertmanager-config`
- `-purger.delete-overrides`
- `-purger.suspend-on-delete` (automatically sets `ingestion_suspended: true` and `queries_suspended: true` in `runtime_config` before writing deletion marks, preventing ingesters from re-creating blocks from in-flight client retries)

`Purger` uses the existing `ruler.NewRuleStore` and `alertstore.NewAlertStore` factories (`rulestore.RuleStore` / `alertstore.AlertStore`) so it works across both object-storage (`bucketclient`) and `configdb` backends without reimplementing storage formats.

#### Offboarding Execution Flow (`POST /purger/delete_tenant`)

When `POST /purger/delete_tenant` is called with `X-Scope-OrgID: <userID>`:

1. **Suspend traffic (if `-purger.suspend-on-delete=true`)**: Set `ingestion_suspended: true` and `queries_suspended: true` in `runtime_config`.
2. **Blocks Storage**: Write `__markers__/<userID>/tenant-deletion-mark.json` (`users.WriteTenantDeletionMark`) in the blocks bucket (existing behavior).
3. **Ruler Storage (if enabled & configured)**:
   - Call `ruleStore.DeleteNamespace(ctx, userID, "")` to delete all rule groups for `<userID>`.
   - On the Ruler pods' next poll cycle (`-ruler.poll-interval`), `Ruler` (`syncRules`) sees the user no longer has rule groups and stops evaluating / tears down the tenant manager.
   - *(Optional enhancement for distributed status accuracy)*: Write `__markers__/<userID>/tenant-deletion-mark.json` in the `rules/` bucket prefix when using `BucketRuleStore` until all rule groups are deleted.
4. **Alertmanager Storage (if enabled & configured)**:
   - Call `alertStore.DeleteAlertConfig(ctx, userID)`.
   - Existing `MultitenantAlertmanager` periodic sync (`deleteUnusedRemoteUserState` and `deleteUnusedLocalUserState` in `pkg/alertmanager/multitenant.go`) automatically detects that `<userID>` no longer has a config, deletes `alertmanager/<userID>/fullstate`, and removes per-tenant local disk directories.
   - Purger can also call `alertStore.DeleteFullState(ctx, userID)` directly if no Alertmanager pod is actively running, or wait for Alertmanager sync to drain local state.
5. **Overrides (if enabled & configured)**:
   - Remove `config.TenantLimits[userID]` from `runtime_config` after Blocks/Ruler/Alertmanager deletion is initiated (or keep the suspension flags until cleanup finishes, then remove `TenantLimits[userID]` once all stores report deleted).

#### Unified Status (`GET /purger/delete_tenant_status`)

Extend `DeleteTenantStatusResponse` with backward-compatible fields:

```json
{
  "tenant_id": "tenant-a",
  "blocks_deleted": true,
  "ruler_deleted": true,
  "alertmanager_deleted": true,
  "overrides_deleted": true,
  "state": "deleted"
}
```

- `blocks_deleted`: Existing `isBlocksForUserDeleted(ctx, userID)` check (no ULID block prefixes remain).
- `ruler_deleted`: `len(ruleStore.ListRuleGroupsForUserAndNamespace(ctx, userID, "")) == 0` (omitted / `nil` if Ruler deletion is not enabled).
- `alertmanager_deleted`: `alertStore.GetAlertConfig(ctx, userID)` returns `alertspb.ErrNotFound` **and** `userID` is not present in `alertStore.ListUsersWithFullState(ctx)` (omitted / `nil` if Alertmanager deletion is not enabled).
- `overrides_deleted`: `userID` is absent from `runtime_config` `TenantLimits` (or only holds suspension metadata before final cleanup).
- `state`: Derived overall state (`deleting` vs `deleted`).

---

### Atomic `runtime_config` Updates

Because both `pkg/overrides/api.go`, `suspend_tenant`/`resume_tenant`, and `Purger` override cleanup mutate the shared `runtime_config` object in bucket storage:

1. **Serialized per-process + Optimistic Concurrency across replicas**:
   - Introduce a shared helper in `pkg/util/runtimeconfig` (reused by `pkg/overrides` and `pkg/purger`) that attaches a monotonic `version` / content-hash or uses object-store conditional writes (`If-Match` / ETag where supported, or a CAS wrapper) with bounded retries on conflict.
2. **Validation isolation**:
   - Ensure mutations for one tenant validate only that tenant's `validation.Limits` before writing so an invalid update cannot poison `runtime_config` for the entire cluster.

## Backward Compatibility & Migration

- **Zero breaking changes to existing Purger callers**: Existing `POST /purger/delete_tenant` and `GET /purger/delete_tenant_status` endpoints retain their routes, `X-Scope-OrgID` contract, and `tenant_id` / `blocks_deleted` JSON fields.
- **Opt-in cross-component scope**: Cross-component deletion (`ruler`, `alertmanager`, `overrides`) and `suspend-on-delete` are gated by explicit flags on `Purger`, defaulting to `false` initially so clusters running `Purger` without `RulerStorage` / `AlertmanagerStorage` / `RuntimeConfig` credentials continue working unchanged.
- **Legacy `enabled_tenants` / `disabled_tenants` flags**: Existing static flags on Compactor, Store Gateway, and Alertmanager continue to work untouched; `ingestion_suspended` / `queries_suspended` compose cleanly alongside them.

## Security & Operational Considerations

- **Admin endpoint isolation**: `/purger/tenants` lists cross-tenant metadata and must only be exposed to cluster administrators (similar to `/ingester/all_user_stats`, `/ruler/rule_groups`, and `/multitenant_alertmanager/configs`), never exposed through tenant-facing ingress routes.
- **No `X-Scope-OrgID` required on `/purger/tenants`**: Unlike `/purger/delete_tenant`, `/purger/tenants` operates across all tenants and registers with `authRequired = false` in `pkg/api/api.go`.
- **Ingester local TSDB cleanup**: When a tenant is suspended and marked for deletion, Ingesters stop accepting new writes, stop shipping new blocks (`TenantDeletionMarkExists`), and close/remove the local idle TSDB once `close_idle_tsdb_timeout` elapses.
- **Eventual consistency**: Because `runtime_config` reloads on `-runtime-config.reload-period` (10s default) and Alertmanager/Ruler poll their stores periodically, suspension and offboarding convergence happen within one poll interval—not instantaneously on the HTTP response.

## Alternatives Considered

1. **Active RPC fan-out from Purger to all services (Ingester, Querier, Ruler, Alertmanager)**:
   - *Rejected* for the same reason noted in [tenant-deletion.md](./tenant-deletion.md): it couples Purger to every component's hash ring, breaks during rolling restarts or temporarily unreachable pods, and requires complex distributed state machines. Using `runtime_config` + storage stores keeps state durable and eventually consistent.
2. **Storing suspension state in a new KV ring key (Consul/Etcd/Memberlist)**:
   - *Rejected*: Requires a mandatory KV store for all clusters and duplicates `runtime_config`'s existing per-tenant override distribution path (`validation.Overrides`), which already reaches every Cortex service.
3. **Keeping `Purger` Blocks-only and automating external scripts**:
   - *Rejected*: Every Cortex operator must independently stitch together 4+ endpoints (`/purger/delete_tenant`, `/ruler/delete_tenant_config`, `/multitenant_alertmanager/delete_tenant_config`, `/api/v1/user-overrides`) plus external proxy rules, with no unified status check.

## Implementation Plan

1. **Phase 1 — Dynamic Suspension & Concurrency-Safe Runtime Config**:
   - Add `ingestion_suspended` and `queries_suspended` to `validation.Limits`, enforce in Distributor, Ingester, Query Frontend, Querier, Store Gateway, Ruler, and Alertmanager.
   - Extract shared concurrency-safe `runtime_config` mutator for `pkg/overrides` and `Purger`.
2. **Phase 2 — Tenant Inventory API (`GET /purger/tenants`) & Suspend/Resume Endpoints**:
   - Wire optional `RuleStore` / `AlertStore` / `RuntimeConfig` readers into `TenantDeletionAPI`.
   - Expose `/purger/tenants`, `/purger/suspend_tenant`, and `/purger/resume_tenant`.
3. **Phase 3 — Unified Cross-Component Deletion & Status**:
   - Wire `RuleStore`, `AlertStore`, and `RuntimeConfig` cleanup into `POST /purger/delete_tenant` and `GET /purger/delete_tenant_status`.
   - Add integration tests covering full offboarding (`active` → `suspended` → `deleting` → `deleted`) in single-binary and microservice modes.

## Open Questions

1. Should `ingestion_suspended` / `queries_suspended` return `403 Forbidden`, `429 Too Many Requests`, or a configurable status code (so Prometheus remote-write clients do not retry indefinitely on `403` vs `429`)?
2. For `GET /purger/tenants`, should `Purger` optionally query Ingester `/ingester/all_user_stats` (or the Ingester ring) to include brand-new tenants whose first 2h block has not yet flushed to object storage, or keep inventory strictly object-storage-backed (`users.Scanner`) for `O(1)` scalability?
3. When `runtime_config` is stored in object storage backends without native `If-Match` / ETag conditional put support across all `objstore.Bucket` implementations, should Cortex add a conditional-write interface to `pkg/storage/bucket` or split API-managed per-tenant overrides into per-tenant objects under a prefix?
