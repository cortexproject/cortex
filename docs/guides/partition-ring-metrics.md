---
title: "Partition ring metrics"
linkTitle: "Partition ring metrics"
weight: 10
slug: partition-ring-metrics
---

With `-ingester.partition-ring.enabled=true` a ring reader (distributor, querier or ruler)
builds only the partition ring for the ingester ring, and returns before it would have built
the instance ring. It therefore registers none of the instance ring's ingester metrics: every
`cortex_ring_members{name="ingester"}` series simply stops being exported when a process
switches, rather than going to zero.

Anything built on those series goes blank. A panel reads no data, a recording rule stops
producing, and an alert that sets no missing-data rule stops evaluating instead of firing.
Port the queries listed below before switching a cluster over.

## Metrics a ring reader exports

All of these carry the `name="ingester"` label that the instance ring's equivalents carry.

| Instance ring | Partition ring | Notes |
| --- | --- | --- |
| `cortex_ring_members{state, zone}` | `cortex_partition_ring_members{state, zone}` | Same labels, and the same `Unhealthy` pseudo-state for a member past its heartbeat timeout. A zone the ring no longer has is reported as zero rather than dropped. |
| none | `cortex_partition_ring_partitions{state}` | Partitions by state. All four states, `PARTITION_NON_READY`, `PARTITION_ACTIVE`, `PARTITION_READONLY` and `PARTITION_DELETED`, are always reported, and `PARTITION_DELETED` is counted even though the ring routes nothing to it. |
| none | `cortex_partition_ring_partition_healthy_members{partition}` | Members of each partition that can take a write. See below. |
| `cortex_ring_tokens_total` | `cortex_partition_ring_tokens_total` | A partition owns the tokens, so the total follows the number of partitions rather than the number of ingesters. |
| `cortex_ring_duplicate_tokens` | `cortex_partition_ring_duplicate_tokens` | The number of extra partitions listing a token another partition already owns. A token listed twice routes to the lexicographically smaller partition ID, so the other partition silently loses that range. |
| `cortex_ring_oldest_member_timestamp{state}` | `cortex_partition_ring_oldest_member_timestamp{state}` | Same labels. |
| `cortex_ring_tokens_owned{member}`, `cortex_ring_member_ownership_percent{member}`, `cortex_ring_member_zonal_ownership_percent{member}` | no equivalent | A partition's tokens are fixed by its index and every member of a partition holds the same series, so there is no per-member ownership to report. Use `cortex_partition_ring_tokens_total` and the per-partition series instead. |

A query written with `or` works on either ring, which is useful while a fleet is part way
through a switch:

```
cortex_ring_members{name="ingester"} or cortex_partition_ring_members{name="ingester"}
```

### Healthy members per partition

`cortex_partition_ring_partition_healthy_members` is the ring's own view of how many members
of a partition can take a write: members that are `ACTIVE` and whose heartbeat is inside
`-ingester.ring.heartbeat-timeout`. It is the same test the write path applies to the
partition it picks, so a partition whose count falls below quorum is one that is rejecting
writes.

It answers which partition is short, which the aggregate state counts cannot. The partitions
down to one healthy member, for example, are:

```
count(cortex_partition_ring_partition_healthy_members{name="ingester"} == 1)
```

The gauge costs one series per partition per reader process. A partition that leaves the ring
has its series deleted rather than set to zero, because a scale-down deletes partitions on
purpose and a series left behind at zero would read as a partition with no healthy members
for as long as the process ran.

A `PARTITION_READONLY` partition takes no writes by design, so a low count on one is expected
rather than a fault. Read the count together with
`cortex_member_partition_ring_partition_state`.

## Metrics an ingester exports

| Instance ring | Partition ring | Notes |
| --- | --- | --- |
| `cortex_member_consul_heartbeats_total` | `cortex_member_partition_ring_heartbeats_total` | Heartbeats attempted, successful or not. |
| none | `cortex_member_partition_ring_heartbeat_failures_total` | Heartbeats that failed to reach the KV store. |
| none | `cortex_member_partition_ring_last_successful_heartbeat_timestamp_seconds` | When a heartbeat last left this instance's entry current in the ring. |
| `cortex_shutdown_duration_seconds{op, status}` | `cortex_member_partition_ring_shutdown_duration_seconds{op, status}` | Same labels. |
| none | `cortex_member_partition_ring_partition_state{state}` | Set to 1 for the state of the partition this instance belongs to, and 0 for every other state. |

The two heartbeat metrics together show a process that is alive but whose heartbeat is not
landing, which the reader-side metrics cannot distinguish from a slow ring update:

```
time() - cortex_member_partition_ring_last_successful_heartbeat_timestamp_seconds{name="ingester"}
```

A member that has not heartbeated for longer than `-ingester.ring.heartbeat-timeout` counts
as `Unhealthy` on the readers, and drops out of its partition's healthy count. A member whose
process has stopped exports nothing at all, so alert on the reader-side series for a dead
member and on these for a stuck one.

## Forgetting a member

A partition takes writes only while its live members cover every zone, so removing any member
of an `ACTIVE` partition, healthy or not, stops that partition taking writes until a new
member joins that zone. The ring page's `forget` therefore answers `409` for a member of an
`ACTIVE` partition unless the request also sets `force=true`, which the page's buttons do not
send. A scale-down that drains a partition to `PARTITION_READONLY` before forgetting its
members needs no `force`. See the
[ingesters ring status API](../api/_index.md#ingesters-ring-status) for the rest of the
page's behaviour.
