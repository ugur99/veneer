---
title: "Multi-Cluster Coordination"
description: "Share one Savings Plan across several clusters without over-committing it, with priority tiers and borrowing."
weight: 50
---

When several clusters share one AWS account's Savings Plans, every Veneer instance reads the same Lumina
metrics and sees the same unused capacity. Without coordination, each one creates a Compute Savings Plan
overlay and steers Karpenter toward on-demand capacity as if that whole discount were its own. Seven
clusters seeing $100/hour of unused commitment all act on the same $100/hour; together they can launch far
more on-demand capacity than the plan covers, and the excess is billed at full on-demand prices.

Multi-cluster coordination makes clusters **claim** a share of that capacity in a shared DynamoDB table
before creating an overlay. Claims across all clusters never exceed the capacity Lumina reports.

{{% pageinfo %}}
Coordination currently applies to **Compute Savings Plan** overlays. Reserved Instance and EC2 Instance
Savings Plan overlays are not coordinated.
{{% /pageinfo %}}

## How It Works

Each reconcile (every 5 minutes), when the decision engine says a Compute SP overlay should exist:

1. **Already holding an active claim?** Keep the overlay. A background loop renews the claim every
   `renewalInterval`.
2. **Otherwise, claim** `minRemainingCapacityDollars` (default $50/hour). The claim succeeds only if the
   total of all active claims, including this one, fits within the remaining capacity Lumina reports.
   The check and the write happen in one DynamoDB transaction, so clusters claiming at the same moment
   cannot jointly over-commit.
3. **Claimed?** Create the overlay. **Denied?** Skip it and try again next reconcile.

When an overlay is removed (utilization rose, capacity dropped), Veneer deletes it **first** and then
releases the claim, so capacity never counts as free while the overlay still exists.

Claims expire after `claimTTL` (default 10 minutes) unless renewed. A crashed cluster stops renewing, and
its capacity becomes available to others once the claim expires. An expired claim is never revived: the
cluster has to claim again.

**Example:** $100/hour unused, seven clusters, $50 claims. Exactly two clusters claim and create overlays,
and they keep them on later reconciles. The other five are denied until capacity is released or expires.

The number of clusters with overlays is just available capacity divided by claim size. Any number of
clusters can run with coordination enabled; the rest simply run without the Compute SP overlay.

## Priority Tiers

By default the first clusters to ask get the capacity. Priority tiers reserve headroom for important
clusters. Each cluster sets `coordination.priority`, and may only claim while the total of **all** claims
stays within its tier's ceiling of the available capacity:

| Tier | Default ceiling | Effect |
|------|-----------------|--------|
| `high` (default) | 100% | No restriction |
| `medium` | 75% | Stops claiming once 75% is claimed, leaving 25% for `high` |
| `low` | 50% | Stops claiming once 50% is claimed |

`priorityCeilingPercent` overrides a cluster's ceiling. Each cluster only constrains itself, so tiers work
without clusters knowing each other's configuration.

**Example:** $150/hour unused, $50 claims, four `low` and three `high` clusters. Even if the low clusters
start first, only one gets a claim ($50 ≤ $75); the next would reach $100 and is denied. The high clusters
fill the remaining $100.

Ceilings round down to whole claims: `medium` at 75% of $100 is $75, which admits one $50 claim.

## Borrowing Idle Headroom

Reserved headroom would sit unused when higher tiers don't need it. With `borrowIdleCapacity: true`
(the default), lower tiers borrow it and give it back on demand:

1. **Demand:** when a cluster is denied capacity, it records a short-lived demand entry with its ceiling.
   It refreshes the entry every reconcile while it keeps being denied, and clears it once it gets a claim.
2. **Borrow:** a claim above the cluster's ceiling (but within total capacity) is admitted and marked
   *borrowed* if no cluster with a higher ceiling is currently waiting.
3. **Give back:** each reconcile, a cluster holding a borrowed claim checks for higher-ceiling demand. If
   there is any, it deletes its overlay and then releases the claim.

**Example:** the four `low` clusters above use all three $50 slots while no high cluster needs them (one
within their share, two borrowed). When the high clusters are denied, the two borrowed slots are returned
within one reconcile and the high clusters claim them. The low claim within its own share is kept.

Borrowing never relaxes the total-capacity check, so it cannot cause over-commitment. Tradeoffs:

- A higher tier waits up to one reconcile (5 minutes) for borrowed capacity, or up to `claimTTL` if the
  borrower crashed.
- Any waiting higher-tier cluster blocks all lower-tier borrowing, even if it could not use that capacity
  itself (for example, a `medium` cluster at its own 75% ceiling still stops `low` clusters from borrowing).
- Claims within a cluster's own share are never taken away. There is no preemption.

Set `borrowIdleCapacity: false` on a cluster for strict reservation.

## Failure Handling

| Situation | Behavior |
|-----------|----------|
| DynamoDB unavailable while claiming or checking a claim | **Fail closed**: no Compute SP overlay is created, and an existing one is removed |
| Checking for higher-tier demand fails | Borrowed claim is kept (borrowing cannot over-commit) |
| Renewal fails | Claim expires after `claimTTL`; the next reconcile claims again if capacity allows |
| Cluster crashes | Its claim expires after `claimTTL` |
| DynamoDB client cannot be created at startup | Veneer exits |

Things to keep in mind:

- **Claims reserve a share of unused capacity, not a spending cap.** Lumina's remaining capacity shrinks as
  clusters use the Savings Plan. New claims are then denied, and the decision engine removes overlays once
  remaining capacity falls below `minRemainingCapacityDollars`.
- **Clocks matter.** Claim expiry is compared against each cluster's clock. Keep clocks synced and
  `claimTTL` well above any skew.
- **Rollout.** Clusters not yet running coordination create overlays without claims and are invisible to
  the others. Enable coordination on every cluster that shares the Savings Plan.

## Setup

1. **Create a DynamoDB table** with partition key `ClusterID` (string), sort key `CapacityType` (string),
   a global secondary index `CapacityTypeIndex` on `CapacityType`, and TTL enabled on `ExpiresAt`.
2. **Grant IAM permissions** on the table and its indexes: `dynamodb:GetItem`, `PutItem`, `UpdateItem`,
   `DeleteItem`, `Query` and **`Scan`**. Claims use `TransactWriteItems`, which is authorized through the
   per-item actions. For a table in another account, set `coordination.dynamodb.roleArn`.
3. **Configure every cluster** with a unique `clusterId`:

```yaml
coordination:
  backend: dynamodb
  clusterId: prod-us-west-2-a        # unique per cluster (DNS-1123 label)
  priority: high                     # high | medium | low
  borrowIdleCapacity: true
  dynamodb:
    tableName: veneer-capacity-coordination
    region: us-west-2
    claimTTL: 10m
    renewalInterval: 5m
    demandTTL: 10m
```

The claim size is `overlays.computeSavingsPlan.minRemainingCapacityDollars`. See the
[configuration reference]({{< relref "../reference/configuration#multi-cluster-coordination" >}}) for all
options and the [metrics reference]({{< relref "../reference/metrics#coordination-metrics" >}}) for
monitoring.
