---
title: "v1.x Guarantees"
linkTitle: "v1.x Guarantees"
weight: 6
slug: v1guarantees
---

For the v1.0 release, we want to provide the following guarantees:

## Flags, Config and minor version upgrades

Upgrading cortex from one minor version to the next should "just work"; that being said, we don't want to bump the major version every time we remove a flag, so we will keep deprecated flags around for 2 minor release.  There is a metric (`deprecated_flags_inuse_total`) you can alert on to find out if you're using a deprecated  flag.

Similarly to flags, minor version upgrades using config files should "just work".  If we do need to change config, we will keep the old way working for two minor version.  There will be a metric you can alert on for this too.

These guarantees don't apply for [experimental features](#experimental-features).

## Reading old data

The Cortex maintainers commit to ensuring future version of Cortex can read data written by versions up to two years old. In practice we expect to be able to read more, but this is our guarantee.

## API Compatibility

Cortex strives to be 100% API compatible with Prometheus (under `/prometheus/*` and `/api/prom/*`); any deviation from this is considered a bug, except:

- Additional API endpoints for creating, removing and modifying alerts and recording rules.
- Additional API around pushing metrics (under `/api/push`).
- Additional API endpoints for management of Cortex itself, such as the ring.  These APIs are not part of the any compatibility guarantees.

## Experimental features

Cortex is an actively developed project and we want to encourage the introduction of new features and capability.  As such, not everything in each release of Cortex is considered "production-ready". We don't provide any backwards compatibility guarantees on these and the config and flags might break.

Currently experimental features are:

- Overrides API
  - Runtime configuration API for managing tenant limits
- Ruler
  - Evaluate rules to query frontend instead of ingesters (enabled via `-ruler.frontend-address`).
  - When `-ruler.frontend-address` is specified, the response format can be specified (via `-ruler.query-response-format`).
  - Federated rule groups (`-ruler.enable-federated-rules`, `-ruler.allowed-federated-tenants`, `-ruler.disallowed-federated-tenants`).
- S3 Server Side Encryption (SSE) using KMS (including per-tenant KMS config overrides).
- Alertmanager:
  - Receiver integrations firewall (configured via `-alertmanager.receivers-firewall.*`)
  - Receivers tenant header (`-alertmanager.receivers-tenant-header-enabled`)
- gRPC Store.
- TLS configuration in gRPC and HTTP clients.
- TLS configuration in Etcd client.
- OpenStack Swift storage support.
- Oracle Cloud Infrastructure (OCI) Object Storage support.
- Alibaba Cloud OSS storage support.
- Metric relabeling in the distributor.
- Ingester: do not unregister from ring on shutdown (`-ingester.unregister-on-shutdown=false`)
- Distributor:
  - Do not extend writes on unhealthy ingesters (`-distributor.extend-writes=false`)
  - Accept multiple HA pairs in the same request (enabled via `-experimental.distributor.ha-tracker.mixed-ha-samples=true`)
  - Accept Prometheus remote write 2.0 request (`-distributor.remote-writev2-enabled=true`)
  - Use a goroutine worker pool for query fan-out calls to ingesters (`-distributor.num-query-workers`)
- Tenant Deletion in Purger, for blocks storage.
- Blocks storage user index
- Store Gateway max concurrent fetched data bytes limit
  - `-blocks-storage.bucket-store.max-concurrent-data-bytes` (int) CLI flag
  - `max_concurrent_data_bytes` (int) field in config file
- Querier: tenant federation
  - `-tenant-federation.regex-matcher-enabled`
  - `-tenant-federation.regex-cache-size`
  - `-tenant-federation.user-sync-interval`
  - `-tenant-federation.allow-partial-data`
- The thanosconvert tool for converting Thanos block metadata to Cortex
- Alertmanager limits
  - notification rate (`-alertmanager.notification-rate-limit` and `-alertmanager.notification-rate-limit-per-integration`)
  - dispatcher groups (`-alertmanager.max-dispatcher-aggregation-groups`)
  - user config size (`-alertmanager.max-config-size-bytes`)
  - templates count in user config (`-alertmanager.max-templates-count`)
  - max template size (`-alertmanager.max-template-size-bytes`)
- Disabling ring heartbeat timeouts
  - `-distributor.ring.heartbeat-timeout=0`
  - `-ring.heartbeat-timeout=0`
  - `-ruler.ring.heartbeat-timeout=0`
  - `-alertmanager.sharding-ring.heartbeat-timeout=0`
  - `-compactor.ring.heartbeat-timeout=0`
  - `-store-gateway.sharding-ring.heartbeat-timeout=0`
- Disabling ring heartbeats
  - `-distributor.ring.heartbeat-period=0`
  - `-ingester.heartbeat-period=0`
  - `-ruler.ring.heartbeat-period=0`
  - `-alertmanager.sharding-ring.heartbeat-period=0`
  - `-compactor.ring.heartbeat-period=0`
  - `-store-gateway.sharding-ring.heartbeat-period=0`
- Vertical sharding at query frontend for range/instant queries
  - `-frontend.query-vertical-shard-size` (int) CLI flag
  - `query_vertical_shard_size` (int) field in runtime config file
- Snapshotting of in-memory TSDB on disk during shutdown
  - `-blocks-storage.tsdb.memory-snapshot-on-shutdown` (boolean) CLI flag
- Out of order samples support
  - `-blocks-storage.tsdb.out-of-order-cap-max` (int) CLI flag
  - `-ingester.out-of-order-time-window` (duration) CLI flag
  - `out_of_order_time_window` (duration) field in runtime config file
- Store Gateway Zone Stable Shuffle Sharding
  - `-store-gateway.sharding-ring.zone-stable-shuffle-sharding` CLI flag
  - `zone_stable_shuffle_sharding` (boolean) field in config file
- Basic Lifecycler (Storegateway, Alertmanager, Ruler) Final Sleep on shutdown, which tells the pod wait before shutdown, allowing a delay to propagate ring changes.
  - `-ruler.ring.final-sleep` (duration) CLI flag
  - `store-gateway.sharding-ring.final-sleep` (duration) CLI flag
  - `alertmanager-sharding-ring.final-sleep` (duration) CLI flag
- OTLP Receiver
  - Ingest delta temporality OTLP metrics (`-distributor.otlp.allow-delta-temporality=true`)
  - Ingest OTLP metrics over gRPC (`-distributor.otlp.grpc-enabled=true`)
- Persistent tokens in the Ruler Ring:
  - `-ruler.ring.tokens-file-path` (path) CLI flag
- String interning for metrics labels
  - Enable string interning for metrics labels by setting `-ingester.labels-string-interning-enabled` on Ingester.
- Query-frontend: query rejection (`-frontend.query-rejection.enabled`)
- Querier: protobuf codec (`-api.querier-default-codec`)
- Querier: Series batch size (`-querier.store-gateway-series-batch-size`)
- Query-frontend: dynamic query splits
  - `querier.max-shards-per-query` (int) CLI flag
  - `querier.max-fetched-data-duration-per-query` (duration) CLI flag
- Ingester/Store-Gateway/Querier: Query rejection
  - `-ingester.query-protection.rejection`
  - `-store-gateway.query-protection.rejection`
  - `-querier.query-protection.rejection`
- Distributor/Ingester: Stream push connection
  - Enable stream push connection between distributor and ingester by setting `-distributor.use-stream-push=true` on Distributor.
  - Enable stream push authentication on Distributor/Ingester. (`-distributor.sign-write-requests-keys`)
  - Add `__type__` and `__unit__` labels to OTLP and remote write v2 requests (`-distributor.enable-type-and-unit-labels`)
  - Handle StartTimestampMs (ST) for remote write v2 samples and histograms, using CreatedTimestamp (CT) as a fallback when ST is not set (`-distributor.enable-start-timestamp`)
- Ingester: Series Queried Metric
  - Enable on Ingester via `-ingester.active-queried-series-metrics-enabled=true`
  - Set the time window to expose via metrics using `-ingester.active-queried-series-metrics-windows=2h`. At least 1 time window is required to expose the metric.
  - `-ingester.active-queried-series-metrics-update-period` metric update interval
  - `-ingester.active-queried-series-metrics-window-duration` each HyperLogLog time window size
  - `-ingester.active-queried-series-metrics-sample-rate` query sampling rate
- Ingester: Regex Matcher Limits
  - Enable regex matcher limits and metrics collection via `-ingester.enable-regex-matcher-limits=true`
  - Per-tenant limits for unoptimized regex matchers:
    - `-validation.max-regex-pattern-length` (int) - maximum pattern length in bytes
    - `-validation.max-label-cardinality-for-unoptimized-regex` (int) - maximum label cardinality
    - `-validation.max-total-label-value-length-for-unoptimized-regex` (int) - maximum total length of all label values in bytes
- HATracker: `-distributor.ha-tracker.enable-startup-sync` (bool) - If enabled, fetches all tracked keys on startup to populate the local cache.
- Querier: Resource-based query eviction
  - `-querier.query-protection.eviction.threshold.cpu-utilization` (float)
  - `-querier.query-protection.eviction.threshold.heap-utilization` (float)
  - `-querier.query-protection.eviction.check-interval` (duration)
  - `-querier.query-protection.eviction.cooldown-period` (int)
  - `-querier.query-protection.eviction.eviction-metric` (string)
  - `-querier.query-protection.eviction.min-query-age` (duration)
  - `-querier.query-protection.eviction.max-evictions-per-cycle` (int)
- Ingester: Active Series Tracker
  - Per-tenant `active_series_trackers` configuration in runtime config overrides
  - Counts active series matching PromQL label matchers and exposes `cortex_ingester_active_series_per_tracker` metric
- Ingester: Lazy regex evaluation on head postings cache miss
  - `-blocks-storage.expanded_postings_cache.head.lazy-matcher-max-cardinality` (int) CLI flag
  - `-blocks-storage.expanded_postings_cache.head.lazy-matcher-simple-cost-ratio` (int) CLI flag
  - `-blocks-storage.expanded_postings_cache.head.lazy-matcher-complex-cost-ratio` (int) CLI flag
  - `-blocks-storage.expanded_postings_cache.head.lazy-matcher-presence-cost-ratio` (int) CLI flag
- Ingester: Ring ownership for limits
  - `-ingester.use-ring-ownership-for-limits` (boolean) CLI flag
  - `-ingester.owned-series-limit-enabled` (boolean) CLI flag
- Ingester: Head Queried Series Metrics
  - Enable on Ingester via `-ingester.head-queried-series-metrics-enabled=true`
  - Tracks unique series queried from head only (not blocks) using HLL
  - `-ingester.head-queried-series-metrics-windows` time windows to report (default: 2h)
  - `-ingester.head-queried-series-metrics-window-duration` HLL sub-window size
  - `-ingester.head-queried-series-metrics-sample-rate` query sampling rate
- Distributor/Querier/Ingester: Partition ring
  - Enable via `-ingester.partition-ring.enabled=true`, which makes the distributor
    and querier read the partition ring, where tokens belong to partitions of one
    ingester per zone, and makes the ingester register in it
  - Requires `-distributor.shard-by-all-labels`, and does not support the memberlist
    KV store
  - Requires the ingesters to run as one StatefulSet per zone, each with its own name,
    with each ingester's instance ID its pod name, `<statefulset>-<ordinal>`, and
    ordinals from 0 to 9999; pod N of each zone joins partition `p-N`, and a new
    ingester whose StatefulSet has a live pod in another zone refuses to start
  - Recommends `-ingester.tokens-file-path`: without it, an ingester whose partition
    ring entry is lost comes back ACTIVE even if it was READONLY
  - Recommends `-distributor.zone-awareness-enabled`: without it, queries fail once 2
    ingesters are unhealthy at a replication factor of 3, so they don't survive a zone
    outage
  - Requires `-ingester.unregister-on-shutdown=false`
  - Ignores `-ingester.use-ring-ownership-for-limits` and
    `-ingester.owned-series-limit-enabled`, with a warning: limits use an equal
    share per ingester
  - Requires the ingesters to run in exactly as many zones as the replication factor
  - Switching a running cluster onto or off the partition ring moves every series to
    other ingesters, and there is no migration path yet:
    - Writes can fail across the cluster while ingesters and distributors are on
      different rings, in either direction. With `-distributor.extend-writes=false`,
      every write fails from the restart of the ingesters in the second zone until
      every distributor has switched
    - Each ingester holds up to about twice its usual in-memory series until head
      compaction removes the series it no longer receives, and they count towards
      series limits
    - After switching back, a tenant whose shuffle shard is smaller than the ring can
      get incomplete query results, with no error, for data written on the partition
      ring until that data is older than `-limits.query-store-after`
  - Changing the replication factor of a running partition ring is not supported: an
    ingester with a higher one takes the partitions it writes to out of the write path
- Parquet storage
  - Parquet Converter: the `-parquet-converter.*` CLI flags, including `-parquet-converter.enabled`,
    `-parquet-converter.max-num-columns` (automatically shards parquet files when the number of columns
    exceeds the configured limit), `-parquet-converter.max-block-label-names` (if enabled, adds a
    no-convert mark and skips blocks with too many label names) and the `-parquet-converter.ring.*`
    ring configuration
  - Querier: `-querier.parquet-queryable-default-block-store`, `-querier.parquet-queryable-fallback-disabled`,
    the `-querier.parquet-queryable.max-fetched-*` limits and `-querier.parquet-shard-cache-*`
  - Store Gateway: `-blocks-storage.bucket-store.parquet-query-concurrency`,
    `-blocks-storage.bucket-store.parquet-shard-cache-*` and the
    `-blocks-storage.bucket-store.parquet-labels-cache.*` /
    `-blocks-storage.bucket-store.parquet-row-ranges-cache.*` cache configuration
- Querier/Ruler: Thanos PromQL engine
  - `-querier.thanos-engine` / `-ruler.thanos-engine` (boolean) CLI flags
  - `-querier.enable-x-functions` / `-ruler.enable-x-functions` (boolean) CLI flags
  - `-querier.optimizers` / `-ruler.optimizers` (string) CLI flags
  - `-querier.decoding-concurrency` / `-ruler.decoding-concurrency` (int) CLI flags
  - `-querier.selector-batch-size` / `-ruler.selector-batch-size` (int) CLI flags
