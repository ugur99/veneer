# Design: Multi-Cluster Savings Plan Coordination

| | |
|---|---|
| **Status** | Implemented. Unit and DynamoDB Local tests cover it. Not yet validated on real clusters |
| **Related issue** | https://github.com/Nextdoor/veneer/issues/212 |
| **Implementation guide** | [`COORDINATION_IMPLEMENTATION.md`](../../COORDINATION_IMPLEMENTATION.md) covers setup, IAM, metrics and troubleshooting |
| **User docs** | [`website/content/en/docs/concepts/coordination.md`](../../website/content/en/docs/concepts/coordination.md) |

This document explains **why** coordination is built the way it is. Operational detail (table setup,
IAM policies, alerts, troubleshooting) lives in the implementation guide.

## 1. Context

Veneer turns unused Savings Plan and Reserved Instance capacity into
[NodeOverlay](https://karpenter.sh/) price adjustments, so Karpenter prefers instances the discount
already covers.

```
Lumina ──(/metrics, scraped)──▶ Prometheus ──(PromQL)──▶ Veneer ──▶ NodeOverlay ──▶ Karpenter
```

- **Lumina** reads Savings Plans, Reserved Instances and EC2 instances from AWS APIs. It exposes
  utilization and remaining capacity as Prometheus metrics.
- **Veneer** runs **in every cluster**. Every 5 minutes it reads those metrics, decides which overlays
  should exist, and writes NodeOverlays into **its own cluster** through the in-cluster API client.
- **Karpenter** applies the overlay's price adjustment when it chooses instance types.

### The problem

A Savings Plan belongs to an AWS account (or organization), not to a cluster. When several clusters
share one, every Veneer reads the same `savings_plan_remaining_capacity`. Each one concludes the full
amount is available to it.

> Seven clusters see **$100/hour** of unused Compute Savings Plan. Each creates a Compute SP overlay
> and steers Karpenter toward on-demand capacity as if the whole $100/hour were its own. Together they
> launch far more on-demand capacity than the plan covers, and the excess is billed at full on-demand
> prices.

Running without overlays wastes the plan. Running with uncoordinated overlays over-commits it.

## 2. Goals and non-goals

### Goals

1. **Never over-commit.** Across all clusters, the capacity acted on never exceeds the remaining
   capacity Lumina reports. This must hold under concurrency, retries and crashes.
2. **Stable overlays.** A cluster that holds capacity keeps its overlay. There is no flapping between
   reconciles.
3. **Self-healing.** A crashed or partitioned cluster releases its share without manual cleanup.
4. **Prioritization.** Operators can reserve headroom for important clusters, without every cluster
   knowing the others' configuration.
5. **No idle reservation.** Reserved headroom is used by lower tiers when higher tiers don't need it.
6. **Backward compatible.** Single-cluster deployments are unchanged. Coordination is off by default.

### Non-goals

- **Spending caps.** A claim reserves a share of *unused* capacity when an overlay is created. Veneer
  cannot limit how much of the plan a cluster with an overlay ends up using.
- **Optimal packing.** Claims are fixed-size. Capacity smaller than one claim is left unused.
- **Coordinating RI and EC2 Instance SP overlays.** These are tied to instance families and regions,
  so contention between clusters is less likely. Only Compute SP overlays are coordinated.
- **Preemption.** A claim within a cluster's own share is never taken away.
- **Cross-region tables.** One table in one region serves all clusters.

## 3. Architecture

```mermaid
flowchart TB
    AWS["AWS account<br/>Compute Savings Plan"]
    Lumina["Lumina"]
    Prom["Prometheus"]
    DDB[("DynamoDB table<br/>claims · demand · lock")]

    subgraph A["Cluster A"]
        VA["Veneer"] --> NA["NodeOverlay"] --> KA["Karpenter"]
    end
    subgraph B["Cluster B"]
        VB["Veneer"] --> NB["NodeOverlay"] --> KB["Karpenter"]
    end
    subgraph C["Cluster N"]
        VC["Veneer"] --> NC["NodeOverlay"] --> KC["Karpenter"]
    end

    AWS --> Lumina --> Prom
    Prom --> VA & VB & VC
    VA <--> DDB
    VB <--> DDB
    VC <--> DDB
```

- Veneer instances **never talk to each other**. The DynamoDB table is the only shared state.
- Whether Lumina and Prometheus are per-cluster or shared does not matter. Every Veneer sees the same
  account-wide numbers either way, which is exactly why coordination is needed.
- The coordinator sits behind an interface (`pkg/coordination/coordinator.go`). With
  `coordination.backend` empty, a no-op coordinator admits every claim, which is the old behavior.

## 4. Design

### 4.1 Claim before create

Each reconcile, after the decision engine says a Compute SP overlay should exist:

```mermaid
flowchart TD
    D["Decision: Compute SP overlay should exist"] --> H{"Holding an<br/>unexpired claim?"}
    H -->|yes, own share| K["Keep overlay"]
    H -->|yes, borrowed| W{"Higher-priority<br/>cluster waiting?"}
    W -->|no| K
    W -->|yes| Y["Yield: delete overlay,<br/>then release claim"]
    H -->|no| T["TryClaim(min(claimSize, remaining))"]
    T -->|admitted| C["Create overlay"]
    T -->|denied| R["Record demand,<br/>skip overlay"]
    H -->|error| F["Fail closed:<br/>no overlay"]
    T -->|error| F
```

- **Claim size** is `overlays.computeSavingsPlan.minRemainingCapacityDollars` (default $50/hour), or
  the remaining capacity if that is smaller.
- **Renewal.** A background loop extends held claims every `renewalInterval` (default 5m). Claims
  expire after `claimTTL` (default 10m).
- **Release.** When the decision flips to "should not exist", Veneer deletes the overlay **first** and
  then releases the claim.

### 4.2 Data model

One DynamoDB table, keyed by `ClusterID` (partition key) and `CapacityType` (sort key). It holds three
kinds of item, all keyed by capacity type:

| Item | `ClusterID` | Purpose |
|------|-------------|---------|
| Claim | `<cluster-id>` | Amount, `ExpiresAt`, `Priority`, `Borrowed` |
| Demand | `#demand#<cluster-id>` | A denied cluster's ceiling and `ExpiresAt` (`demandTTL`) |
| Lock | `#lock` | `LockVersion` counter that serializes admission |

Cluster IDs are DNS-1123 labels, so they cannot contain `#`. The demand and lock keys therefore cannot
collide with a real cluster. The table's TTL on `ExpiresAt` removes stale items in the background, but
correctness never depends on it: readers check `ExpiresAt` themselves.

### 4.3 Atomic admission

The core correctness problem is the check-then-write race. If two clusters each read "$50 free" and
each write a $50 claim, $100 ends up claimed against $50 of capacity. DynamoDB cannot run a conditional
write over a *sum of items*, so admission is serialized with an optimistic lock:

1. Read the lock item's version `V` (strongly consistent `GetItem`).
2. Read all claims and demand for the capacity type (strongly consistent `Scan`).
3. Check, in memory:
   - **Capacity:** `total + requested ≤ available`. Otherwise deny with `insufficient_capacity`.
   - **Priority ceiling:** `total + requested ≤ available × ceiling%`. Otherwise borrow (§4.5) or deny
     with `priority_ceiling`.
4. `TransactWriteItems`, all or nothing:
   - lock `V → V+1`, conditional on the version still being `V`;
   - put this cluster's claim, conditional on it not existing or being expired;
   - delete this cluster's demand record.
5. If the transaction is cancelled because another cluster won the race, retry from step 1 with
   jittered backoff, up to 10 times.

Any admission that commits must have seen every claim committed before it, because each commit bumps
the version that every other admission checks. Releases and renewals don't touch the lock. A release
can only free capacity, and a renewal can't change the total, so neither can cause over-commitment.

### 4.4 Priority tiers

Each cluster sets `coordination.priority`:

| Tier | Ceiling | Effect |
|------|---------|--------|
| `high` (default) | 100% | Unrestricted |
| `medium` | 75% | Stops claiming once 75% of available capacity is claimed |
| `low` | 50% | Stops claiming once 50% is claimed |

`priorityCeilingPercent` overrides a cluster's ceiling. The check compares the total of **all**
clusters' claims against **this** cluster's ceiling. Each cluster only constrains itself, so tiers work
without any shared priority configuration. Higher tiers get headroom because lower tiers stop early.

### 4.5 Borrowing idle headroom

Strict ceilings waste capacity when higher tiers are idle. With `borrowIdleCapacity` (default on):

1. **Demand.** A cluster that is denied (for capacity or for its ceiling) writes a demand record with
   its ceiling. It refreshes the record every reconcile while it is still denied, and deletes it in the
   same transaction that admits its claim.
2. **Borrow.** A claim above the cluster's ceiling, but still within total capacity, is admitted and
   marked `Borrowed`. This only happens if no cluster with a **higher** ceiling has active demand.
3. **Give back.** Each reconcile, a cluster holding a borrowed claim checks for higher-ceiling demand.
   If there is any, its decision becomes "should not exist": it deletes the overlay and then releases
   the claim. The waiting cluster gets the capacity on its next attempt.

Borrowing never relaxes the capacity check in §4.3, so it cannot cause over-commitment. It only
decides *who* gets capacity, never *how much* is handed out.

## 5. Key decisions

| Decision | Rationale |
|----------|-----------|
| **Decentralized: one Veneer per cluster, shared table** | NodeOverlays are cluster-local resources. A central controller would need write access to every cluster and would become a single point of failure for all of them. |
| **DynamoDB** | Veneer already runs on AWS with IAM, so the table needs no extra infrastructure. It offers strongly consistent reads, transactions and TTL, and its cost is negligible at a few operations per cluster every 5 minutes. |
| **Lock item + transaction**, not a per-item conditional write | Over-commitment depends on the *sum* of claims, which a single-item condition cannot express. A version counter makes every admission observe all earlier ones. |
| **Fixed-size claims** | Simple and predictable. Claim count = capacity ÷ claim size. Proportional claims are listed under future work. |
| **Leases (TTL + renewal)**, not explicit ownership | Crashed and partitioned clusters free capacity without operator action. |
| **Expired claims are never revived** | Once a claim has expired, another cluster may already have counted that capacity as free. Renewal is conditional on the claim being unexpired, and a lapsed cluster must claim again through admission. |
| **Delete overlay before releasing the claim** | Capacity is never counted as free while an overlay still steers Karpenter toward it. |
| **Fail closed on claim errors** | If Veneer can't tell who holds capacity, keeping or creating an overlay risks over-commitment. Losing a discount for a few minutes is cheaper than paying on-demand prices for excess capacity. |
| **Fail open on demand-check errors** | Borrowing can't over-commit, so a failed check only delays giving capacity back. Deleting a working overlay here would cost money for no safety gain. |
| **Ceilings are self-imposed** | No cluster needs to know the others' tiers, so adding or re-tiering a cluster needs no coordination. |
| **Borrowing on by default** | Without it, reserved headroom sits idle whenever higher tiers are quiet. That is the common case, and wasting it defeats the purpose of Veneer. |
| **Demand records carry the ceiling** | Borrowers only yield to clusters that rank above them. Demand from equal or lower tiers doesn't trigger giveback. |

## 6. Alternatives considered

| Alternative | Why not |
|-------------|---------|
| **Central Veneer for all clusters** | Needs credentials for every cluster and is a single point of failure. It also breaks the existing "Veneer in each cluster" deployment model. |
| **Static per-cluster budgets in config** | Unused budgets can't move between clusters, and every change to the plan or the fleet means editing every cluster's config. |
| **Kubernetes Lease or etcd as the shared store** | Clusters don't share an API server. Picking one cluster to host it would couple every cluster's availability to that one. |
| **Per-item conditional writes only** | Cannot enforce a limit on the *sum* of claims (§4.3). This was the original approach, and tests showed it admitted every cluster. |
| **Leader election, where one cluster gets all the capacity** | Wastes capacity whenever the leader can't use all of it, and gives no way to share between clusters. |
| **Preemption by higher tiers** | Pulling an overlay from a cluster that is using its own share causes churn and surprise. Borrowing gives most of the benefit while only reclaiming capacity that was explicitly borrowed. |
| **Strict tiers without borrowing** | Leaves reserved headroom idle. It is still available per cluster with `borrowIdleCapacity: false`. |

## 7. Trade-offs and known limitations

- **Claims reflect a snapshot, not usage.** As winning clusters use the plan, Lumina's remaining
  capacity shrinks. New claims are then denied, and the decision engine removes overlays once remaining
  capacity falls below `minRemainingCapacityDollars`. That threshold is also the claim size, so the two
  can't be tuned separately.
- **Giveback latency.** A higher tier waits up to one reconcile (5m) for borrowed capacity, or up to
  `claimTTL` if the borrower crashed.
- **Conservative demand.** Any higher-ceiling demand blocks all lower-tier borrowing, even when the
  demander couldn't use the freed band. For example, a `medium` cluster at its own 75% ceiling still
  stops `low` clusters from borrowing the 75–100% band.
- **Sticky borrowed flag.** A claim stays `Borrowed` even if later releases bring it within the ceiling.
  It yields on the next higher-tier demand and can then re-claim within its share, which causes brief
  churn.
- **Clock skew.** Expiry is compared against each cluster's own clock, in whole seconds. Clocks must be
  synced, and `claimTTL` must be well above any skew.
- **Partial rollout.** Clusters without coordination create overlays without claims and are invisible
  to the others. Every cluster sharing the plan must enable coordination.
- **Contention ceiling.** Admission is serialized per capacity type. At 5-minute reconciles this is
  far from a bottleneck, but very large fleets reconciling in lockstep may need more retries.
- **Scan cost.** Admission scans the table, filtered to the capacity type. The table holds a few items
  per cluster, so this is cheap, but it grows linearly with the number of clusters.

## 8. Testing strategy

- **Reconciler unit tests** (`pkg/reconciler/metrics_coordination_test.go`) use a fake coordinator. They
  cover every branch in §4.1: keep, yield, fail closed and fail open.
- **Multi-cluster simulation** (`pkg/coordination/multi_cluster_integration_test.go`) uses DynamoDB
  Local. Several real reconcilers, each with its own fake Kubernetes client, share one mock Prometheus
  and one table. Scenarios cover 7 clusters sharing $100/hour, expiry, crashes, renewal, capacity
  exhaustion, concurrent reconciles, priority tiers and borrowing. An invariant check asserts throughout
  that claimed capacity never exceeds available capacity. The suite runs under `-race` and skips when
  DynamoDB Local is unreachable.
- **Not yet done:** validation on real clusters (see the implementation guide's E2E section).

## 9. Future work

- **Proportional claims:** size claims by need rather than a fixed amount.
- **Guaranteed shares and preemption:** let a tier reclaim its own share, not only borrowed capacity.
- **Sharper demand:** only yield the band the demander can actually use.
- **Multi-region:** a global table, or one table per region.
- **Coordinating RI and EC2 Instance SP overlays** if contention between clusters shows up in practice.
