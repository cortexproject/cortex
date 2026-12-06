---
title: "Config for horizontally scaling the Ruler"
linkTitle: "Config for horizontally scaling the Ruler"
weight: 10
slug: ruler-sharding
---

## Context

One option to scale the ruler is by scaling it horizontally. However, with multiple ruler instances running, they will need to coordinate to determine which instance will evaluate which rule. Similar to the ingesters, the rulers establish a hash ring to divide up the responsibilities of evaluating rules.

## Config

In order to enable sharding in the ruler, the following flag needs to be set:

```
  -ruler.enable-sharding=true
```

In addition, the ruler requires its own ring to be configured, for instance:

```
  -ruler.ring.consul.hostname=consul.dev.svc.cluster.local:8500
```

The only configuration that is required is to enable sharding and configure a key-value store. From there, the rulers will shard and handle the division of rules automatically.

Unlike ingesters, rulers do not hand over responsibility: all rules are re-sharded randomly every time a ruler is added to or removed from the ring.

## High availability

Ruler high availability has two independent parts:

- **Evaluation HA** keeps recording rules and alerts evaluating when the ruler responsible for a rule group becomes unavailable.
- **API HA** lets the ruler API serve rule-group state from replicas, including backup copies held by rulers that are not the active evaluator.

Both parts require ruler sharding and a configured ruler ring. The HA features and their configuration are experimental.

### Evaluation HA

Set the ruler ring replication factor to more than `1` and enable HA evaluation:

```yaml
ruler:
  enable_sharding: true
  enable_ha_evaluation: true
  liveness_check_timeout: 1s
  ring:
    replication_factor: 3
```

The equivalent flags are `-ruler.enable-sharding=true`, `-ruler.ring.replication-factor=3`, and `-ruler.enable-ha-evaluation=true`.

With replication enabled, replicas receive backup copies of rule groups. The active replica evaluates a group while the other replicas keep its backup. If the active ruler fails or becomes unreachable, another replica can take over evaluation. Non-primary rulers use the liveness check and `-ruler.liveness-check-timeout` (default `1s`) before evaluating the group; increase the timeout if normal ring or network latency causes unnecessary failover, and keep it small enough that an unavailable primary is detected promptly.

Run at least three replicas when using `replication_factor: 3`, and spread them across failure domains. If zone awareness is available, set `-ruler.ring.zone-awareness-enabled=true` and configure the ruler instances with their availability zones. The replication factor also sets the minimum per-tenant shard size.

### API HA

Enable the ruler API and use the same ring replication factor:

```yaml
ruler:
  enable_api: true
  ring:
    replication_factor: 3
    zone_awareness_enabled: true
```

The equivalent flags are `-ruler.enable-api=true`, `-ruler.ring.replication-factor=3`, and, when zones are configured, `-ruler.ring.zone-awareness-enabled=true`. API requests can then use the replicated rule-group state instead of depending on a single ruler. During propagation or failover, replicas can briefly report different evaluation state. If duplicate rules in the Prometheus rules and alerts responses are a problem, the experimental `-experimental.ruler.api-deduplicate-rules=true` option keeps the rule with the latest evaluation timestamp.

See the [configuration reference](../configuration/config-file-reference.md#ruler_config) for all ruler ring, tenant-sharding, and storage options.

## Ruler Storage

The ruler supports six kinds of storage (configdb, Azure, GCS, S3, Swift, local).  Most kinds of storage work with the sharded ruler configuration in an obvious way,  i.e. configure all rulers to use the same backend.

The local implementation reads [Prometheus recording rules](https://prometheus.io/docs/prometheus/latest/configuration/recording_rules/) off the local filesystem.  This is a read-only backend that does not support the creation and deletion of rules through [the API](../api/_index.md#ruler).  Despite the fact that it reads the local filesystem, this method can still be used in a sharded ruler configuration if the operator takes care to load the same rules to every ruler.  For instance, this could be accomplished by mounting a [Kubernetes ConfigMap](https://kubernetes.io/docs/concepts/configuration/configmap/) onto every ruler pod.

A typical local config may look something like:
```
  -ruler-storage.backend=local
  -ruler-storage.local.directory=/tmp/cortex/rules
```

With the above configuration, the ruler would expect the following layout:
```
/tmp/cortex/rules/<tenant id>/rules1.yaml
                             /rules2.yaml
```
Yaml files are expected to be in the [Prometheus format](https://prometheus.io/docs/prometheus/latest/configuration/recording_rules/#recording-rules).


