---
date: 2026-12-17
title: "Partition Ring: Keep Writes Flowing When Ingesters Fail in Different Zones"
linkTitle: Partition Ring
tags: [ "blog", "cortex", "ingester", "ring", "replication" ]
categories: [ "blog" ]
projects: [ "cortex" ]
description: >
  The experimental partition ring groups ingesters into fixed replica sets, one ingester per zone, so two ingesters down in different zones usually fail no writes at all instead of failing requests across the whole cluster. Learn how it works, when it helps, and how to run it.
author: Eric K ([@TheKongers](https://github.com/TheKongers))
---

## Introduction

Cortex writes every series to several ingesters, three by default, and a write succeeds once a majority of them have it. So any one ingester can go down and writes carry on. A second one down costs quorum on only a small slice of series, but that slice turns up in almost every request, and a request fails if any of its series does. Two ingesters down at the same time can fail a large share of remote write requests across the cluster, with every other ingester healthy.

The partition ring is a new, experimental ring that changes which ingesters replicate together, so the same two failures usually fail no writes at all. It's based on the [partition ring proposal](../../../../../docs/proposals/partition-ring-multi-az-replication/) and you turn it on with `-ingester.partition-ring.enabled`.

## Why Two Ingesters Can Fail So Many Writes

The instance ring hashes each series and walks the ring from there to find its replicas, so every series gets its own set. The series in one request land on many different sets of three ingesters, and with two ingesters down, a few of those sets contain both. Those series reach only one replica, they miss quorum, and the distributor fails the whole request. OTLP requests fail the same way.

With zone awareness on and three zones, two ingesters in the same zone never hold the same series, so this takes two in different zones. Without zone awareness, any two will do.

Any one series is unlikely to need both down ingesters. With three zones of n ingesters each, it's about 1 in n². A request carries a lot of series though, and it only takes one. Prometheus sends up to 2,000 samples per request by default. Here's the share of requests that fail with two ingesters down in different zones, assuming three zones, replication factor 3 and evenly spread tokens:

| Ingesters | 100 series per request | 1,000 series | 2,000 series |
|-----------|------------------------|--------------|--------------|
| 30 (10 per zone) | 63% | over 99% | over 99% |
| 90 (30 per zone) | 11% | 67% | 89% |
| 300 (100 per zone) | 1% | 10% | 18% |

Senders retry failed requests, so that share of writes keeps failing and retrying for as long as both ingesters are down. A few things move your numbers:

- **Smaller clusters and bigger requests** make it worse.
- **Shuffle sharding** makes it worse for tenants whose shard includes both ingesters, since the math then runs on the shard's size instead of the cluster's.
- **Sharding by metric name**, the default, hashes the metric name instead of the series, so count metric names per request instead of series.

## How the Partition Ring Works

The partition ring splits the token space into partitions, and each partition holds exactly one ingester per zone. Tokens belong to partitions, not to ingesters. A distributor hashes a series, finds its partition, and writes it to every ingester in that partition with the same quorum as before.

```
        p-0               p-1               p-2
  +--------------+  +--------------+  +--------------+
  | ingester-a-0 |  | ingester-a-1 |  | ingester-a-2 |
  | ingester-b-0 |  | ingester-b-1 |  | ingester-b-2 |
  | ingester-c-0 |  | ingester-c-1 |  | ingester-c-2 |
  +--------------+  +--------------+  +--------------+
```

Two ingesters down in different zones now only matter if they're in the same partition. With n ingesters per zone that's 1 chance in n, so 1 in 30 for the 90-ingester cluster above. The rest of the time no write fails, because every partition still has two of its three replicas. Two down in the same zone, or a whole zone down, is fine too. When the two do share a partition, it loses quorum and every request with a series in it fails, which for big requests is nearly all of them.

On average both rings lose the same share of series. The partition ring keeps those series together in one partition instead of scattering them through every request, and since one bad series fails a whole request, that's what keeps the other requests going.

Replication also becomes predictable. Whatever `ingester-a-1` holds, `ingester-b-1` and `ingester-c-1` hold too, which makes it a lot easier to reason about where data lives during an incident.

### Partitions follow your StatefulSets

Ingesters run as one StatefulSet per zone, and pod N of each zone joins partition `p-N`. The partition comes from the pod name, so there's nothing to set per ingester. That lines up with how StatefulSets already behave:

- A restarted pod keeps its name and its disk, so it comes back to the same partition.
- Scaling every zone down by one removes the highest-numbered pod in each zone, which is exactly one whole partition.
- A partition's tokens are generated from its number, so they're the same every time and evenly spread.

Outside Kubernetes, give each ingester an instance ID of the same shape with `-ingester.lifecycler.ID`: `<name>-<N>`, with a different name in each zone.

### Partition states

A partition's state follows its members:

- **ACTIVE** once every zone has an ACTIVE member. Only ACTIVE partitions take writes.
- **READONLY** while any of its members is READONLY. Writes for its range go to the next ACTIVE partition, and reads still reach it.
- **NON_READY** otherwise, for example while a new partition is still waiting on a zone.
- **DELETED** once it's been removed.

Reads always go to the partition that owns the token, whatever its state, so data in a draining partition stays queryable.

## When It Helps

The partition ring is worth it when:

- **Your replication factor is 3 or more.** With 2, a write needs both replicas, so one ingester down already fails its series on either ring.
- **Individual ingesters fail, and sometimes two overlap.** Crashes, OOM kills, lost nodes. One ingester down, or a whole zone with zone awareness, is already fine on the instance ring.
- **Your requests are big for your cluster.** On 300 ingesters with 100-series requests the instance ring only fails about 1% of them, so a switch may not be worth it.

## Enabling It

Set `-ingester.partition-ring.enabled=true` on ingesters, distributors, queriers and rulers. The partition ring also needs:

- **One StatefulSet per zone**, each with its own name, and the instance ID left as the pod name. That's the default, since the ID defaults to the hostname. Pods are numbered from 0 to 9999.
- **As many zones as the replication factor.** An ingester in an extra zone refuses to start. A zone is just the `-ingester.availability-zone` label, so it doesn't have to be a cloud availability zone, and a cluster in two AZs can still run three zones. It won't survive losing the AZ that holds two of them, but three replicas in two AZs can't survive losing an AZ on the instance ring either.
- **`-distributor.shard-by-all-labels=true`.** It's off by default. Turning it on moves series too, and queries can no longer go to just the ingesters holding the queried metric.
- **`-ingester.unregister-on-shutdown=false`**, so a restarted ingester keeps its place in its partition.
- **Consul, etcd or DynamoDB** as the KV store. Memberlist isn't supported yet.

Two more are recommended. `-distributor.zone-awareness-enabled`, so queries survive a zone outage. And `-ingester.tokens-file-path`, which records the partition an ingester's disk belongs to: a pod whose file names a different partition refuses to start instead of serving the wrong series.

```yaml
distributor:
  shard_by_all_labels: true

ingester:
  partition_ring:
    enabled: true
  lifecycler:
    availability_zone: zone-a  # zone-b and zone-c in the other two StatefulSets
    tokens_file_path: /data/tokens
    unregister_on_shutdown: false
    ring:
      kvstore:
        store: consul
      replication_factor: 3
      zone_awareness_enabled: true
```

## Scaling Down

Scaling down removes one partition at a time and builds on the READONLY state from the [scaling guide](../../../../../docs/guides/ingesters-scaling-up-and-down/):

1. Set the highest-numbered ingester in each zone to READONLY. The partition stops taking writes as soon as one of them is.

   ```bash
   curl -X POST "http://ingester-a-5:8080/ingester/mode" -d 'mode=READONLY'
   curl -X POST "http://ingester-b-5:8080/ingester/mode" -d 'mode=READONLY'
   curl -X POST "http://ingester-c-5:8080/ingester/mode" -d 'mode=READONLY'
   ```

2. Wait for `-querier.query-ingesters-within`, so queries no longer need those ingesters.
3. Scale each zone's StatefulSet down by one.
4. Forget the three members from the ring page. The last forget deletes the partition.

   ```bash
   curl -X POST "http://distributor:8080/ingester/ring" -d 'forget=ingester-a-5'
   ```

Forgetting a member of an ACTIVE partition answers `409` unless you add `force=true`, because it would stop that partition taking writes. A drained partition doesn't need it.

## Seeing What's Going On

The ring page at `/ingester/ring` shows every partition with its state, tokens and members, as HTML or JSON. There are new metrics too, like `cortex_partition_ring_partitions{state}`, `cortex_partition_ring_members{state, zone}` and `cortex_partition_ring_partition_healthy_members{partition}`.

Once a process switches, the instance ring's `cortex_ring_*` ingester metrics stop being exported, so port your dashboards and alerts first. The [partition ring metrics guide](../../../../../docs/guides/partition-ring-metrics/) lists the replacements.

## Before You Switch

The partition ring is experimental, and there's no migration path for a running cluster yet. Switching moves nearly every series to a different ingester, so:

- Writes can fail while ingesters and distributors are on different rings.
- Each ingester holds up to about twice its usual in-memory series until head compaction drops the ones it no longer receives.

A few instance ring features don't apply either. `/ingester/renewTokens` answers `400`, since a partition's tokens are fixed by its number, and limits based on ring ownership fall back to an equal share per ingester. The full list is in the [v1 guarantees](../../../../../docs/configuration/v1guarantees/).

A new cluster, or one you can switch during a maintenance window, is the place to start. Moving a running cluster between rings is the next part of the proposal.

## Conclusion

The partition ring makes replication behave closer to the way you'd expect: two ingesters down in different zones usually fail no writes at all, instead of failing requests all over the cluster. Partitions map straight onto zonal StatefulSets, so restarts and scaling keep working the way they already do. Try it on a test cluster and let us know how it goes.
