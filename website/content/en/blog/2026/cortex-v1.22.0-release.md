---
date: 2026-12-16
title: "Announcing Cortex v1.22.0"
linkTitle: "Announcing Cortex v1.22.0"
tags: [ "blog", "cortex", "release" ]
categories: [ "blog" ]
projects: [ "cortex" ]
description: >
  Cortex v1.22.0 is out with 245 pull requests from 30 contributors, featuring production-ready native histograms, resource-based query protection, sharded Parquet support, OCI Object Storage, and expanded per-tenant controls.
author: Charlie Le ([@CharlieTLe](https://github.com/CharlieTLe))
---

We are excited to announce the release of **Cortex v1.22.0**!

This release includes **245 pull requests from 30 contributors**, including **11 first-time contributors**. Thank you to everyone who authored PRs, reviewed code, reported issues, and tested release candidates.

Below is a closer look at the major features in v1.22.0 — including **concrete operator scenarios**, **configuration examples**, and the **expected impact** you can plan for when rolling them out.

---

## 1. Native Histograms Graduate from Experimental

Native histogram ingestion (`-blocks-storage.tsdb.enable-native-histograms`) has officially graduated from experimental status ([#7789](https://github.com/cortexproject/cortex/pull/7789)). Separately, all remaining production histograms in Cortex's own metrics now expose both native and classic formats ([#7636](https://github.com/cortexproject/cortex/pull/7636)).

### Scenario
You run high-cardinality HTTP or gRPC latency histograms across hundreds of microservices. With classic Prometheus histograms, each metric with 15–20 static `le` buckets multiplies your active series count by 17–22× (buckets + `_sum` + `_count`), driving up ingester memory, WAL size, and compaction cost — while still giving coarse quantile estimates when latencies shift outside pre-defined bucket boundaries.

### Configuration Example
```yaml
limits:
    enable_native_histograms: true
```
Or via CLI flag:
```bash
-blocks-storage.tsdb.enable-native-histograms=true
```

### Expected Impact
- **Active series reduction:** Replacing a 20-bucket classic histogram with a single native histogram reduces active series for that metric by **~95% (22 series → 1 series)**.
- **Memory & storage footprint:** For histogram-heavy workloads, fewer series means lower ingester memory and a smaller TSDB index. Native histograms also give finer quantile estimates without the need to choose bucket boundaries in advance.

---

## 2. Resource-Based Query Protection & Smarter Error Classification

Keeping multi-tenant query paths healthy under unpredictable PromQL workloads is one of the hardest parts of operating Cortex at scale. v1.22.0 introduces four complementary layers of defense.

### A. Resource-Based Throttling & Query Eviction ([#7442](https://github.com/cortexproject/cortex/pull/7442), [#7488](https://github.com/cortexproject/cortex/pull/7488))

#### Scenario
A single tenant runs an expensive multi-week regex query that spikes a querier pod's heap to 90%+ or saturates CPU. Previously, the pod would either stall all concurrent queries for every other tenant or get OOM-killed by Kubernetes — triggering retries that cascade to neighboring querier pods.

#### Configuration Example
```bash
# Reject new queries when a querier is already under pressure
# Enable the resource monitor (required for the thresholds below)
-resource-monitor.resources=cpu,heap

-querier.query-protection.rejection.threshold.cpu-utilization=0.80
-querier.query-protection.rejection.threshold.heap-utilization=0.80

# Evict the single heaviest in-flight query if utilization climbs further
-querier.query-protection.eviction.threshold.cpu-utilization=0.90
-querier.query-protection.eviction.threshold.heap-utilization=0.90
-querier.query-protection.eviction.check-interval=1s
```
Monitor rejected requests via `cortex_querier_rejected_requests_total`.

#### Expected Impact
- **OOMKill elimination:** By shedding load at **80%** and evicting the heaviest offender at **90%** (checked every **1s**), queriers recover within seconds instead of crashing and restarting (which typically takes 15–60s of pod churn and lost cache warmth).
- **Blast radius reduction:** Instead of 100% of in-flight queries on a pod failing during an OOMKill, only the **1 heaviest query** is canceled while healthy tenant queries continue uninterrupted.

---

### B. Query Timeout Classification ([#7374](https://github.com/cortexproject/cortex/pull/7374))

#### Scenario
Your query SLO tracks 5XX error rates to page on-call engineers. When a user writes a runaway PromQL expression that spends 55 seconds inside the PromQL engine and hits the 60s timeout, Cortex previously returned `503 Service Unavailable` — burning your cluster's error budget and paging on-call for a user query problem.

#### Configuration Example
```yaml
frontend:
  query_stats_enabled: true # Required by timeout classification, also on queriers
querier:
  timeout: 1m
  timeout_classification_enabled: true
  timeout_classification_deadline: 59s       # Fires 1s before a 60s upstream timeout
  timeout_classification_eval_threshold: 40s # >= 40s spent in PromQL eval => 422
```

#### Expected Impact
- **Cleaner SLOs & fewer false pages:** Queries spending **≥ 40s of a 59s deadline** in PromQL evaluation are returned as **`422 Unprocessable Entity`** instead of `503`. Timeouts caused by expensive user queries no longer count against your 5XX SLO, so they stop paging on-call.

---

### C. Store Gateway Concurrent Data-Byte Guard (Experimental, [#7271](https://github.com/cortexproject/cortex/pull/7271))

#### Scenario
Multiple long-range queries hit the same store-gateway simultaneously, fetching large postings, series, and chunks buffers concurrently via `Series()` calls and exhausting pod memory.

#### Configuration Example
```bash
# Cap concurrently processed postings/series/chunks bytes per store-gateway
-blocks-storage.bucket-store.max-concurrent-data-bytes=2147483648
```

#### Expected Impact
- **Predictable memory ceiling:** Bounds concurrent `Series()` memory consumption to a hard cap (e.g., **2 GiB** on an 8–16 GiB pod) and returns a **querier-retryable error** instead of letting the kernel OOM-kill the store-gateway and drop all active RPCs.

---

## 3. Parquet Storage & Querying Advances

Cortex's Parquet storage and querying pipeline takes a major step forward in v1.22.0 for large-scale historical queries ([#7610](https://github.com/cortexproject/cortex/pull/7610), [#7624](https://github.com/cortexproject/cortex/pull/7624), [#7478](https://github.com/cortexproject/cortex/pull/7478), [#7455](https://github.com/cortexproject/cortex/pull/7455)).

### Scenario
You have tenants with high label-name diversity (e.g., Kubernetes workloads with dynamic pod annotations or OpenTelemetry resource attributes) whose TSDB blocks exceed the Parquet format's **32,767-column limit**, causing block conversion to fail. At the same time, repeated historical queries over large Parquet files re-scan row-group filtering metadata on every request.

### Configuration Example
```bash
# (Experimental) Shard Parquet output when a block has too many unique label names.
# Sharding only happens when this flag is set.
-parquet-converter.max-num-columns=10000
```
Pair this with the new **Parquet row ranges cache** on queriers and store-gateways, and inspect parquet-converter ring membership via the new **Parquet converter ring status page**.

### Expected Impact
- **No more column-limit conversion failures (Experimental, opt-in):** Once `-parquet-converter.max-num-columns` is set, blocks exceeding **32,767 unique label names** that previously failed conversion now shard cleanly into multiple Parquet files and are queried seamlessly in parallel.
- **Faster repeated historical queries:** Caching Parquet row ranges avoids redundant row-group filtering work on repeated dashboard refreshes, reducing cold/warm filtering latency and object-storage metadata reads.

---

## 4. Expanded Per-Tenant Multi-Tenancy Controls

In a shared cluster, one-size-fits-all global settings force awkward compromises between small teams and massive workloads. v1.22.0 moves several key controls into per-tenant runtime limits.

### A. Per-Tenant Query Time Ranges & HA Failover Timeout ([#7160](https://github.com/cortexproject/cortex/pull/7160), [#7323](https://github.com/cortexproject/cortex/pull/7323), [#7481](https://github.com/cortexproject/cortex/pull/7481), [#7919](https://github.com/cortexproject/cortex/pull/7919))

#### Scenario
Most tenants can safely query ingesters for 12h and store-gateways after 2h, but a high-volume tenant with bursty dashboards is overloading ingesters with 12h lookbacks — or a tenant with slower Prometheus HA scrape intervals (e.g., 60s) experiences premature HA failovers at the global 30s default.

#### Configuration Example (Runtime Config Overrides)
```yaml
overrides:
  high-volume-tenant:
    query_ingesters_within: 4h
    query_store_after: 2h
    shuffle_sharding_ingesters_lookback_period: 4h
  slow-scrape-tenant:
    ha_tracker_failover_timeout: 90s
```

#### Expected Impact
- **Lower ingester query load:** Shortening `query_ingesters_within` from **12h → 4h** for a heavy tenant moves 8 of the 12 hours of ingester lookback onto horizontally scalable store-gateways, without changing behavior for any other tenant.
- **Fewer spurious HA failovers:** Tuning `ha_tracker_failover_timeout` (e.g., **30s → 90s**) per tenant eliminates false replica switches for slow-scraping Prometheus pairs without slowing failover for critical 15s-scrape tenants.

---

### B. Customizable Per-Tenant Alert Generator URLs ([#7302](https://github.com/cortexproject/cortex/pull/7302), [#7458](https://github.com/cortexproject/cortex/pull/7458))

#### Scenario
Different teams in your multi-tenant cluster use different visualization frontends — Team A uses Grafana Explore with a specific datasource UID, while Team B uses Perses. Previously, alert `GeneratorURL` links pointed to a single global format that didn't open directly in each team's UI.

#### Configuration Example (Runtime Config Overrides)
```yaml
overrides:
  team-grafana:
    ruler_alert_generator_url_template: >-
      {{ .ExternalURL }}/explore?schemaVersion=1&panes=%7B%22a%22:%7B%22datasource%22:%22prom-uid%22,%22queries%22:%5B%7B%22refId%22:%22A%22,%22expr%22:%22{{ urlquery (jsonEscape .Expression) }}%22%7D%5D%7D%7D&orgId=1
```

#### Expected Impact
- **Faster incident triage:** On-call engineers go from alert notification straight into a pre-populated PromQL query in their team's UI in **1 click** instead of manually copying expressions and switching datasources, with `jsonEscape` preventing broken URLs on quotes and regexes.

---

### C. Label-Matched Active Series Trackers (Experimental, [#7476](https://github.com/cortexproject/cortex/pull/7476))

#### Scenario
A tenant's active series count jumps by 500k overnight, and you need to know *which* metric family, cluster, or namespace caused the spike — without running expensive cardinality queries against ingesters.

#### Configuration Example (Runtime Config Overrides)
```yaml
overrides:
  payments-prod:
    active_series_trackers:
      - name: http_metrics
        matchers: '{__name__=~"http_.*"}'
      - name: checkout_ns
        matchers: '{namespace="checkout"}'
```
Query the resulting series directly via `cortex_ingester_active_series_per_tracker`.

#### Expected Impact
- **Real-time cardinality attribution:** Gives continuous, low-overhead visibility into active series per label matcher (including regexes), so you can find the source of a cardinality spike on a dashboard instead of running ad-hoc PromQL or TSDB inspection.

---

## 5. Oracle Cloud Infrastructure (OCI) Object Storage ([#7718](https://github.com/cortexproject/cortex/pull/7718))

### Scenario
You run workloads on Oracle Cloud Infrastructure and previously had to rely on S3-compatibility shims or cross-cloud object storage for Cortex blocks, ruler rules, and Alertmanager state.

### Configuration Example
```yaml
blocks_storage:
  backend: oci
  oci:
    bucket: cortex-blocks
    compartment_ocid: ocid1.compartment.oc1..example
    region: us-ashburn-1
```

### Expected Impact
- **Native OCI integration & lower egress cost:** Eliminates S3-compatibility translation layers and avoids **cross-cloud egress fees** by keeping TSDB blocks, ruler rules, and Alertmanager state natively inside OCI Object Storage in the same region.

---

## 6. Operational & Performance Improvements

### Distributor Query Worker Pool (Experimental, [#7623](https://github.com/cortexproject/cortex/pull/7623))
- **Scenario:** Rulers with wide ingester fan-out spawn thousands of short-lived goroutines per second, spending noticeable CPU growing goroutine stacks (`runtime.copystack`).
- **Example:** `-distributor.num-query-workers=256` (falls back to spawning a goroutine if all workers are busy).
- **Expected Impact:** Eliminates `runtime.copystack` overhead — measured at **~8% CPU savings** on rulers with wide ingester fan-out.

### Memberlist Cluster Labels ([#7385](https://github.com/cortexproject/cortex/pull/7385))
- **Scenario:** Staging and production Cortex clusters share a VPC or overlapping DNS/service discovery, creating a risk of accidental cross-cluster gossip joins that corrupt hash rings.
- **Example:**
  ```bash
  # Step 1 (rolling restart): disable verification everywhere, no label yet
  -memberlist.cluster-label-verification-disabled=true

  # Step 2 (rolling restart, once step 1 is on every pod): add the label
  -memberlist.cluster-label=cortex-prod-us-west
  -memberlist.cluster-label-verification-disabled=true

  # Step 3 (rolling restart, once step 2 is on every pod): enforce the label
  -memberlist.cluster-label=cortex-prod-us-west
  -memberlist.cluster-label-verification-disabled=false
  ```
- **Expected Impact:** Members discard any gossip packet or stream whose cluster label doesn't match their own, so a misconfigured staging pod can no longer join (and corrupt) the production hash ring. The three-step rollout lets you adopt labels on a live cluster without partitioning gossip mid-rollout.

### PromQL Engine Series Batching ([#7763](https://github.com/cortexproject/cortex/pull/7763))
- **Scenario:** High-cardinality instant queries in the Thanos PromQL engine allocate all series iterators upfront, creating sharp memory spikes on queriers and rulers.
- **Example:** `-querier.selector-batch-size=1024` and `-ruler.selector-batch-size=1024` (`0` disables batching).
- **Expected Impact:** Allocates iterators lazily per batch and releases them after each batch on instant queries, significantly lowering **peak per-query memory** for high-cardinality selectors.

### Prometheus Remote Write 2.0 Start Timestamps (Experimental, [#7371](https://github.com/cortexproject/cortex/pull/7371))
- **Scenario:** Short-lived jobs or freshly restarted services emit counter metrics whose first scrape already has a non-zero value; without a start timestamp, `rate()` / `increase()` under-counts the initial increment.
- **Example:** `-distributor.enable-start-timestamp=true`
- **Expected Impact:** Accurately ingests sample/histogram-level `StartTimestamp (ST)` (with fallback to `CreatedTimestamp (CT)` for pre-Prometheus v3.8.0 senders), eliminating missed first-interval counter increments.

### Head-Only Queried Series Metric (Experimental, [#7500](https://github.com/cortexproject/cortex/pull/7500))
- **Scenario:** You want to know how much of your ingester head memory is actually being queried so you can right-size retention, drop unused metrics, or tune `query_ingesters_within`.
- **Example:** `-ingester.head-queried-series-metrics-enabled=true` → exposes `cortex_ingester_queried_head_series` via HyperLogLog.
- **Expected Impact:** Directly compare `cortex_ingester_queried_head_series` against `cortex_ingester_memory_series` to see how many head series are never queried, and use that to guide metric relabeling or tiering.

### Runtime & Container Base Image Upgrades
- Built on **Go 1.27.3**, **Prometheus v3.9.1**, **Alertmanager v0.33.0**, and **gRPC v1.83.0**.
- Official container images now use **distroless** base images — shrinking image attack surface (no shell or package manager in the container) and reducing CVE noise in container vulnerability scanners.

---

## Important Upgrade Notes

Before upgrading to v1.22.0, review the `[CHANGE]` entries in the [full release notes](https://github.com/cortexproject/cortex/releases/tag/v1.22.0). A few items require action prior to rollout:

1. **Removed Deprecated Flags Fail Startup:** Cortex removes `-ruler.evaluation-delay-duration`, `-querier.ingester-metadata-streaming`, `-<prefix>.fifocache.size`, and eight no-op flags (such as `-querier.iterators`, `-querier.ingester-streaming`, and `-blocks-storage.tsdb.wal-compression-enabled`). Passing any of these flags will stop Cortex at startup.
2. **Audit Runtime Configs for `ruler_evaluation_delay_duration`:** Because Cortex decodes runtime configs strictly, a leftover `ruler_evaluation_delay_duration` override will cause startup or reload failures (`cortex_runtime_config_last_reload_successful == 0`). Run `grep -r ruler_evaluation_delay_duration` across your runtime configs and migrate to `ruler_query_offset` before upgrading.
3. **Strict `query_ingesters_within` Validation:** When both are positive, `query_ingesters_within` must now be **strictly less than** `-blocks-storage.tsdb.close-idle-tsdb-timeout` — both in static config and in every per-tenant runtime override. Equal values are no longer accepted and will fail startup or runtime config reloads.
4. **Deprecated in v1.22.0 (Removal in v1.24.0):** `-blocks-storage.tsdb.max-exemplars` (use per-tenant `max_exemplars`) and the old `querier.*` names for the per-tenant query time range settings are now formally deprecated and emit warnings (`deprecated_flags_inuse_total`).

---

## Getting Started & Community

You can download Cortex v1.22.0 and read the full changelog on the [GitHub release page](https://github.com/cortexproject/cortex/releases/tag/v1.22.0).

If you have questions, want to share feedback on the new features, or are interested in contributing to Cortex v1.23.0, join us on the [CNCF Slack (`#cortex`)](https://cloud-native.slack.com/messages/cortex) or attend our bi-weekly community calls.

Thanks again to all 30 contributors who made v1.22.0 possible!
