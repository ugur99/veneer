# Multi-Cluster Coordination Implementation

**Date**: 2025-01-12
**Issue**: https://github.com/Nextdoor/veneer/issues/212
**Status**: Implemented and covered by unit and DynamoDB Local integration tests; not yet validated on real clusters

## Problem Statement

7 EKS clusters independently query the same Prometheus endpoint, each seeing "$100/hour remaining" Compute Savings Plan capacity. All clusters simultaneously create overlays → massive over-provisioning.

## Solution Implemented

DynamoDB-backed distributed coordination using atomic capacity claims with TTL-based lease expiration.

- **Claim before create**: a cluster must hold a capacity claim before it creates an overlay
- **Capacity-bounded, atomic admission**: a claim is admitted only if all active claims still fit in
  the capacity Lumina reports; admission is serialized per capacity type with a DynamoDB transaction
- **Keep what you hold**: a cluster that already holds an active claim keeps its overlay; renewal extends it
- **Auto-expiration**: claims expire after `claimTTL` (default 10m), so crashed clusters free capacity
- **Background renewal**: active claims are renewed every `renewalInterval` (default 5m); expired claims
  are never revived
- **Priority tiers**: lower tiers stop claiming at a ceiling, reserving headroom for higher tiers
- **Borrowing**: lower tiers may use idle reserved headroom and give it back when a higher tier asks
- **Fail closed**: if DynamoDB is unavailable, clusters do not create (and remove) Compute SP overlays
  rather than risk over-committing; see [Failure Handling and Caveats](#failure-handling-and-caveats)

---

## Code Layout

| File | Responsibility |
|------|----------------|
| `pkg/coordination/coordinator.go` | `Coordinator` interface, `ClaimRequest`/`ClaimResult`/`Claim`, `DenialKind`, `ErrClaimNotHeld` |
| `pkg/coordination/noop.go` | Single-cluster mode (`backend: ""`): every claim succeeds, nothing is ever asked back |
| `pkg/coordination/dynamodb.go` | DynamoDB implementation: transactional admission, priority ceilings, borrowing, demand records |
| `pkg/config/config.go` | `coordination.*` settings, defaults, env overrides, validation |
| `pkg/reconciler/metrics.go` | Claim before create, keep held claims, yield borrowed claims, renewal loop, release after delete |
| `pkg/metrics/metrics.go` | `veneer_coordination_*` metrics and coordination decision reasons |
| `cmd/main.go` | Builds the DynamoDB or no-op coordinator; exits if the DynamoDB client cannot be created |

**`Coordinator` interface**: `TryClaim`, `RenewClaim`, `ReleaseClaim`, `GetTotalClaimed`, `GetMyClaim`,
`HigherPriorityDemand`, `Close`.

### DynamoDB Schema

One table, keyed by `ClusterID` (partition) and `CapacityType` (sort). It holds three kinds of items:

| Item | `ClusterID` | Attributes | Purpose |
|------|-------------|------------|---------|
| Claim | `<cluster-id>` | `ClaimedAmount`, `ClaimTimestamp`, `ExpiresAt`, `OverlayName`, `Priority`, `Borrowed` | One per cluster per capacity type |
| Lock | `#lock` | `LockVersion` | Serializes admission for a capacity type |
| Demand | `#demand#<cluster-id>` | `DemandCeiling`, `Priority`, `ExpiresAt` | "This cluster was recently denied capacity" |

- Cluster IDs are validated as DNS-1123 labels, which cannot contain `#`, so lock and demand keys never
  collide with real clusters.
- Only claims carry `ClaimTimestamp`, so lock and demand items never count toward claim totals and are
  absent from the sparse `CapacityTypeIndex` GSI.
- `ExpiresAt` is the table's TTL attribute; DynamoDB eventually deletes expired claims and demands.
  Veneer never relies on that: expiry is checked on every read.

---

## Configuration Schema

### Minimal Configuration (Single-Cluster)
```yaml
# Coordination disabled by default (backward compatible)
coordination:
  backend: ""  # Empty = disabled
```

### Full Configuration (Multi-Cluster)
```yaml
coordination:
  backend: "dynamodb"
  clusterId: "prod-us-west-2-cluster-1"  # REQUIRED, unique per cluster
  priority: high                 # high | medium | low (default: high)
  # priorityCeilingPercent: 60   # optional override of the tier's ceiling
  borrowIdleCapacity: true       # borrow unused higher-tier headroom (default: true)
  dynamodb:
    tableName: "veneer-capacity-coordination"
    region: "us-west-2"
    roleArn: "arn:aws:iam::123456789012:role/VeneerCoordinationRole"  # Optional
    claimTTL: 10m
    renewalInterval: 5m
    demandTTL: 10m                 # how long a denial blocks lower-tier borrowing
```

### Environment Variable Overrides
```bash
VENEER_COORDINATION_BACKEND=dynamodb
VENEER_COORDINATION_CLUSTER_ID=prod-us-west-2-cluster-1
VENEER_COORDINATION_PRIORITY=high
VENEER_COORDINATION_PRIORITY_CEILING_PERCENT=60
VENEER_COORDINATION_BORROW_IDLE_CAPACITY=true
VENEER_COORDINATION_DYNAMODB_DEMAND_TTL=10m
VENEER_COORDINATION_DYNAMODB_TABLE_NAME=veneer-capacity-coordination
VENEER_COORDINATION_DYNAMODB_REGION=us-west-2
VENEER_COORDINATION_DYNAMODB_ROLE_ARN=arn:aws:iam::123456789012:role/VeneerCoordinationRole
VENEER_COORDINATION_DYNAMODB_CLAIM_TTL=10m
VENEER_COORDINATION_DYNAMODB_RENEWAL_INTERVAL=5m
```

---

## DynamoDB Table Setup

### Create Table (AWS CLI)
```bash
aws dynamodb create-table \
  --table-name veneer-capacity-coordination \
  --attribute-definitions \
      AttributeName=ClusterID,AttributeType=S \
      AttributeName=CapacityType,AttributeType=S \
  --key-schema \
      AttributeName=ClusterID,KeyType=HASH \
      AttributeName=CapacityType,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST \
  --global-secondary-indexes \
      '[{
          "IndexName": "CapacityTypeIndex",
          "KeySchema": [{
              "AttributeName": "CapacityType",
              "KeyType": "HASH"
          }],
          "Projection": {"ProjectionType": "ALL"}
      }]' \
  --region us-west-2

# Enable TTL
aws dynamodb update-time-to-live \
  --table-name veneer-capacity-coordination \
  --time-to-live-specification "Enabled=true,AttributeName=ExpiresAt" \
  --region us-west-2
```

### CloudFormation Template
```yaml
Resources:
  VeneerCoordinationTable:
    Type: AWS::DynamoDB::Table
    Properties:
      TableName: veneer-capacity-coordination
      BillingMode: PAY_PER_REQUEST
      AttributeDefinitions:
        - AttributeName: ClusterID
          AttributeType: S
        - AttributeName: CapacityType
          AttributeType: S
      KeySchema:
        - AttributeName: ClusterID
          KeyType: HASH
        - AttributeName: CapacityType
          KeyType: RANGE
      GlobalSecondaryIndexes:
        - IndexName: CapacityTypeIndex
          KeySchema:
            - AttributeName: CapacityType
              KeyType: HASH
          Projection:
            ProjectionType: ALL
      TimeToLiveSpecification:
        Enabled: true
        AttributeName: ExpiresAt
```

### IAM Policy (Same Account)

`TryClaim` uses `TransactWriteItems`, which has no IAM action of its own: DynamoDB
authorizes each item operation inside it (`PutItem`, `UpdateItem`). `Scan` is required
for the strongly consistent claim total used for admission.

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Action": [
      "dynamodb:GetItem",
      "dynamodb:PutItem",
      "dynamodb:UpdateItem",
      "dynamodb:DeleteItem",
      "dynamodb:Query",
      "dynamodb:Scan"
    ],
    "Resource": [
      "arn:aws:dynamodb:*:*:table/veneer-capacity-coordination",
      "arn:aws:dynamodb:*:*:table/veneer-capacity-coordination/index/*"
    ]
  }]
}
```

### IAM Policy (Cross-Account)
**In Coordination Account (where DynamoDB table lives):**
```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Principal": {
      "AWS": [
        "arn:aws:iam::CLUSTER1_ACCOUNT:role/VeneerServiceAccount",
        "arn:aws:iam::CLUSTER2_ACCOUNT:role/VeneerServiceAccount"
      ]
    },
    "Action": "sts:AssumeRole",
    "Resource": "arn:aws:iam::COORDINATION_ACCOUNT:role/VeneerCoordinationRole"
  }]
}
```

**In Each Cluster Account:**
```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Action": "sts:AssumeRole",
    "Resource": "arn:aws:iam::COORDINATION_ACCOUNT:role/VeneerCoordinationRole"
  }]
}
```

---

## Dependencies Added

Run `go mod tidy` to fetch:
- `github.com/aws/aws-sdk-go-v2/config`
- `github.com/aws/aws-sdk-go-v2/service/dynamodb`
- `github.com/aws/aws-sdk-go-v2/service/sts`
- `github.com/aws/aws-sdk-go-v2/credentials/stscreds`

---

## How It Works

### Claim Lifecycle

**1. Claim (Every 5 minutes during reconciliation)**
```
Decision Engine: "Compute SP overlay should exist"
    ↓
Calculate claim amount: min($50, totalRemaining)
    ↓
Already hold an unexpired claim? (GetMyClaim)
  - Yes → keep overlay, renewal loop extends the claim
  - No  → TryClaim
    ↓
TryClaim (atomic, serialized per capacity type):
  1. Read lock item version V            (consistent GetItem)
  2. Sum active claims                   (consistent Scan)
  3. Deny if total + $50 > available     (insufficient_capacity)
  4. Above ceiling% × available: borrow if allowed and no higher-tier
     demand record is active, else deny (priority_ceiling)
  5. TransactWriteItems: lock V → V+1  +  Put claim  +  Delete own demand
     - lost race → retry with fresh view (max 10, jittered backoff)
  - If claimed → Create overlay
  - If denied  → Write demand record, skip overlay creation
    ↓
Record metrics: claim_attempts_total{result="success|success_borrowed|denied|denied_priority|error"}
```

**2. Renewal (Every 5 minutes in background)**
```
Check if overlay exists
    ↓
If exists: RenewClaim (UpdateItem to extend ExpiresAt)
  - Conditional on the claim still being unexpired: an expired claim may
    already have been counted as free by another cluster, so it must be
    re-acquired through TryClaim (returns ErrClaimNotHeld)
    ↓
Record metrics: claim_duration_seconds{operation="renew"}
```

**3. Release (On overlay deletion)**
```
Delete overlay from Kubernetes
    ↓
ReleaseClaim (DeleteItem from DynamoDB)
    ↓
Record metrics: claimed_capacity = 0
```

### Example Scenario (7 Clusters, $100 Remaining)

**Cluster 1**:
- Queries Prometheus: $100 remaining
- Claims $50 → **Success** (now $50 total claimed)
- Creates overlay ✅

**Cluster 2**:
- Queries Prometheus: $100 remaining
- Claims $50 → **Success** (now $100 total claimed)
- Creates overlay ✅

**Clusters 3-7**:
- Query Prometheus: $100 remaining
- Claim $50 → **Denied** (capacity exhausted)
- Skip overlay creation ❌

**After 5 minutes (Cluster 1's utilization rises)**:
- Cluster 1 deletes overlay
- Cluster 1 releases $50 claim (now $50 total claimed)
- Cluster 3 claims $50 → **Success**
- Cluster 3 creates overlay ✅

### Priority Tiers

Each cluster sets `coordination.priority`. A tier may only claim while the total of
**all** active claims (every tier's) stays within its ceiling of available capacity:

| Tier | Default ceiling | Meaning |
|------|-----------------|---------|
| `high` (default) | 100% | Unrestricted; same as before priorities existed |
| `medium` | 75% | Leaves 25% for `high` |
| `low` | 50% | Leaves 50% for `medium`/`high` |

`priorityCeilingPercent` overrides a cluster's ceiling. Each cluster only constrains
itself, so tiers work without clusters knowing each other's config.

Example: $150/h available, $50 claims. Four `low` clusters start first: one claims
($50 ≤ $75), the next is denied ($100 > $75, `denied_priority`). Three `high` clusters
start later and fill the remaining $100. Without priorities the lows would hold all
three slots.

Caveats:
- **No preemption of a tier's own share**: a claim within the cluster's ceiling is
  never taken away; higher tiers get it once it is released or expires.
- **Ceilings round down to whole claims**: `medium` at 75% of $100 = $75 admits one $50 claim.

### Borrowing Idle Headroom

With `borrowIdleCapacity: true` (default), lower tiers use headroom that higher
tiers aren't using, and give it back when they ask:

1. **Demand**: when a claim is denied for capacity, the coordinator writes a demand
   record (`ClusterID = "#demand#<cluster>"`, its ceiling, `ExpiresAt = now + demandTTL`).
   The denied cluster refreshes it every reconcile; a successful claim deletes it.
2. **Borrow**: a claim above the ceiling (but within available capacity) is admitted
   and marked `Borrowed` if no cluster with a **higher ceiling** has active demand.
3. **Give back**: each reconcile, a cluster holding a borrowed claim checks for
   higher-ceiling demand. If any, it deletes its overlay and then releases the claim.

Same example: four `low` clusters alone hold all three $50 slots (one within their $75
share, two borrowed). When `high` clusters are denied, the two borrowed slots are
returned within one reconcile and the highs claim them; the in-share low claim stays.

Borrowing never relaxes the `total ≤ available` check, and capacity is only released
after the overlay is deleted, so the Savings Plan is never over-committed.

Tradeoffs:
- **Giveback latency**: higher tiers wait up to one reconcile (5m) of the borrower,
  or up to `claimTTL` if the borrower crashed.
- **Conservative demand**: any higher-ceiling demand blocks all lower-tier borrowing,
  even if the demander could not use the borrowed band (e.g. a `medium` cluster at
  its own 75% ceiling still stops `low` borrowing the 75–100% band).
- **Sticky flag**: a claim stays `Borrowed` even if other releases later bring it
  within the ceiling; it yields on the next demand and can re-claim within its share.

Metrics: `success_borrowed` claim attempts; decision reasons
`reserved_for_higher_priority` and `yielded_to_higher_priority`.

---

## Failure Handling and Caveats

### How each failure is handled

| Failure | Behavior | Why |
|---------|----------|-----|
| DynamoDB client cannot be created at startup | Process exits | Misconfiguration should be loud |
| `GetMyClaim` or `TryClaim` fails during a reconcile | **Fail closed**: overlay not created; an existing one is deleted and its claim released | Without knowing who holds capacity, keeping an overlay could over-commit |
| Too much contention (`TryClaim` loses 10 transaction races in a row) | Treated as a `TryClaim` failure (fail closed) | Retries again next reconcile |
| Writing a demand record fails | Treated as a `TryClaim` failure | The claim was denied anyway |
| `HigherPriorityDemand` fails for a borrowed claim | **Fail open**: borrowed claim kept, error logged | Borrowing never risks over-commit; this only delays giving capacity back |
| `RenewClaim` fails | Logged (`renew_failed`); the claim expires after `claimTTL` | Next reconcile re-claims if capacity allows, otherwise the overlay is removed |
| `RenewClaim` on an expired claim | Refused with `ErrClaimNotHeld` | Another cluster may already have taken that capacity |
| `ReleaseClaim` fails after the overlay is deleted | Logged (`release_failed`); claim lingers until `claimTTL` | Capacity is unavailable to others for at most one TTL |
| Cluster crashes | Its claim expires after `claimTTL`, its demand after `demandTTL` | No manual cleanup needed |

### Caveats

- **Claims are measured against Lumina's *remaining* capacity.** As winning clusters launch nodes and use
  the Savings Plan, Lumina's remaining capacity drops. Claims are not reduced to match, so new claims get
  denied (correct). Separately, the decision engine removes a cluster's overlay once remaining capacity
  falls below `minRemainingCapacityDollars`, which releases its claim. Claims reserve a share of what was
  *unused*, not a long-term spending allocation.
- **A claim is a reservation, not a spending cap.** Veneer cannot stop a cluster with an overlay from using
  more of the Savings Plan than it claimed.
- **Clock skew.** Each cluster compares `ExpiresAt` against its own clock, in whole seconds. Skew between
  clusters shifts when a claim counts as expired; keep clocks synced (NTP) and `claimTTL` well above any skew.
- **Claim size is `minRemainingCapacityDollars`.** The same setting is the decision engine's minimum
  remaining capacity, so claim size and creation threshold cannot be tuned independently.

---

## Observability

### Metrics

| Metric | Labels | Meaning |
|--------|--------|---------|
| `veneer_coordination_claim_attempts_total` | `cluster_id`, `capacity_type`, `result` | Claim attempts. `result`: `success`, `success_borrowed`, `denied`, `denied_priority`, `error` |
| `veneer_coordination_claimed_capacity_dollars_per_hour` | `cluster_id`, `capacity_type` | This cluster's claim: set on success, reset to 0 on release (not on silent expiry) |
| `veneer_coordination_total_claimed_capacity_dollars_per_hour` | `capacity_type` | Total claimed by all clusters, as seen at this cluster's last claim attempt |
| `veneer_coordination_errors_total` | `reason` | `claim_failed`, `renew_failed`, `release_failed` |
| `veneer_coordination_claim_duration_seconds` | `operation` | Latency of `claim`, `renew`, `release` |
| `veneer_decision_total` | `capacity_type`, `should_exist`, `reason` | Coordination-related `reason` values: `reserved_for_higher_priority`, `yielded_to_higher_priority` |

`capacity_type` is `compute_savings_plan` for Compute SP claims. A plain `denied` means the pool is full or
the cluster already holds a claim; `denied_priority` means capacity remains but is reserved for higher tiers.

### Useful Queries

**Claim success rate** (borrowed claims count as success):
```promql
sum(rate(veneer_coordination_claim_attempts_total{result=~"success|success_borrowed"}[5m])) by (cluster_id)
/
sum(rate(veneer_coordination_claim_attempts_total[5m])) by (cluster_id)
```

**Capacity distribution**:
```promql
veneer_coordination_claimed_capacity_dollars_per_hour
```

**Borrowing activity**: how often lower tiers borrow and give back:
```promql
sum(rate(veneer_coordination_claim_attempts_total{result="success_borrowed"}[30m])) by (cluster_id)
sum(rate(veneer_decision_total{reason="yielded_to_higher_priority"}[30m]))
```

**Coordination errors**:
```promql
sum(rate(veneer_coordination_errors_total[5m])) by (reason) > 0
```

**DynamoDB P99 latency**:
```promql
histogram_quantile(0.99,
  sum(rate(veneer_coordination_claim_duration_seconds_bucket[5m])) by (le, operation)
)
```

### Alerts

**Pool exhausted (contention)**: `denied` only, so priority reservations don't page:
```yaml
alert: VeneerCoordinationHighDenials
expr: sum(rate(veneer_coordination_claim_attempts_total{result="denied"}[5m])) by (cluster_id) > 0
for: 30m
annotations:
  summary: "Cluster {{ $labels.cluster_id }} keeps being denied: shared Savings Plan capacity is fully claimed"
```

**Priority starvation** (optional): a lower-tier cluster that never gets capacity:
```yaml
alert: VeneerCoordinationPriorityStarvation
expr: |
  sum(rate(veneer_coordination_claim_attempts_total{result="denied_priority"}[1h])) by (cluster_id) > 0
  unless
  sum(rate(veneer_coordination_claim_attempts_total{result=~"success|success_borrowed"}[6h])) by (cluster_id) > 0
for: 1h
annotations:
  summary: "{{ $labels.cluster_id }} has been held back by higher priority tiers for hours"
```

**Coordination errors** (Compute SP overlays are being withheld while this fires):
```yaml
alert: VeneerCoordinationErrors
expr: sum(rate(veneer_coordination_errors_total{reason="claim_failed"}[5m])) > 0
for: 10m
annotations:
  summary: "Coordination failing; clusters fail closed and do not create Compute SP overlays"
```

**DynamoDB slow**:
```yaml
alert: VeneerCoordinationSlow
expr: histogram_quantile(0.99, sum(rate(veneer_coordination_claim_duration_seconds_bucket[5m])) by (le)) > 0.5
for: 10m
annotations:
  summary: "DynamoDB coordination operations slow (P99 > 500ms)"
```

---

## Testing

| Layer | Location | Needs | Runs in `make test` |
|-------|----------|-------|---------------------|
| Unit | `pkg/config/config_test.go`, `pkg/metrics/metrics_test.go`, `pkg/coordination/noop_test.go` | nothing | yes |
| Reconciler | `pkg/reconciler/metrics_coordination_test.go` (fake coordinator) | nothing | yes |
| Multi-cluster integration | `pkg/coordination/multi_cluster_integration_test.go` | DynamoDB Local | yes, **skipped** if DynamoDB Local is unreachable |
| Coordinator integration (legacy) | `pkg/coordination/integration_test.go` | DynamoDB Local, `-tags=integration`, dummy AWS credentials | no |
| E2E | real clusters | AWS, EKS, Karpenter | no |

The multi-cluster tests run real `MetricsReconciler`s, each with its own fake Kubernetes client, against
one mock Prometheus server and one DynamoDB Local table. They assert the cluster-wide invariant (claims
never exceed capacity, no overlay without a claim) continuously, not just at the end. Scenarios:
basic claiming (7 clusters, $100, exactly 2 win and stay), claim expiration and failover, crash recovery,
renewal, capacity exhaustion, a 100ms-interval stress test, concurrent `TryClaim` races, renewal refusal,
reclaiming an expired own claim, zero capacity, priority ceilings (sequential, concurrent, full
reconcilers) and borrowing (coordinator and full reconcilers).

```bash
docker run -d -p 8000:8000 amazon/dynamodb-local     # override with DYNAMODB_ENDPOINT
./bin/go/bin/go test -race ./pkg/coordination/ -run 'MultiCluster|Coordinator' -v

# Legacy tag-gated tests do not set credentials themselves:
AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test \
  ./bin/go/bin/go test -race -tags=integration ./pkg/coordination/ -run TestIntegration_
```

Tests shorten `claimTTL`/`renewalInterval` to seconds by overriding the loaded config, bypassing the
1-minute validation floor that protects production.

### E2E (not yet done)
1. Deploy to several real clusters sharing one Savings Plan
2. Enable coordination with a shared DynamoDB table
3. Verify claimed totals never exceed remaining capacity, and that priority tiers and borrowing behave as above

---

## Migration Guide

### Phase 1: Code Deployment (Backward Compatible)
1. Deploy updated Veneer to all clusters
2. Coordination disabled by default (`backend: ""`)
3. No behavioral changes

### Phase 2: Enable Coordination
1. Create DynamoDB table (see above)
2. Grant the IAM policy above, including `dynamodb:Scan` (same account), or the cross-account roles
3. Update each cluster's config:
   ```yaml
   coordination:
     backend: "dynamodb"
     clusterId: "unique-cluster-id"  # Different per cluster!
     dynamodb:
       tableName: "veneer-capacity-coordination"
       region: "us-west-2"
   ```
4. Rolling restart of all clusters
5. Monitor metrics

Clusters still running without coordination during the rollout create overlays without claims and are
invisible to the others, so the Savings Plan can be over-committed until every cluster is enabled.
All clusters start as `priority: high` (the default), which behaves exactly like coordination without tiers.

### Phase 2b: Introduce Priority Tiers (optional)
1. Set `coordination.priority: low` (or `medium`) on less important clusters; leave production `high`
2. Keep `borrowIdleCapacity: true` (default) to use idle headroom, or set `false` for strict reservation
3. Changing a tier affects new claims only; claims already held are kept until released or expired

### Phase 3: Verify
- Check `veneer_coordination_claim_attempts_total` shows the expected `success` / `denied` / `denied_priority` mix
- Verify `veneer_coordination_total_claimed_capacity_dollars_per_hour` ≈ Prometheus remaining
- Confirm over-provisioning eliminated

---

## Troubleshooting

Coordination logs carry the cluster ID and overlay name. Useful messages: `Capacity claim denied`
(with `denied_by` and `reason`), `Capacity claimed successfully` (with `borrowed`),
`Yielding borrowed capacity to higher-priority demand`, `Failed to claim capacity`,
`Failed to renew capacity claim`.

To inspect the table directly:
```bash
aws dynamodb scan --table-name veneer-capacity-coordination --consistent-read \
  --projection-expression "ClusterID, CapacityType, ClaimedAmount, ExpiresAt, Priority, Borrowed, DemandCeiling"
```

### Issue: All claims denied
**Symptom**: `veneer_coordination_claim_attempts_total{result="denied"}` for all new clusters
**Cause**: active claims already fill the remaining capacity Lumina reports
**Fix**:
- Compare `veneer_savings_plan_remaining_capacity_dollars` with
  `veneer_coordination_total_claimed_capacity_dollars_per_hour`
- Reduce `overlays.computeSavingsPlan.minRemainingCapacityDollars` (the claim size, default $50) to fit
  more clusters

### Issue: A lower-priority cluster never gets an overlay
**Symptom**: `result="denied_priority"`; decision reason `reserved_for_higher_priority`
**Cause**: total claims already exceed this cluster's ceiling (`low` 50%, `medium` 75%), and either
borrowing is disabled or a higher-tier cluster is waiting (log reason ends with
`not borrowing because a higher-priority cluster is waiting`)
**Fix**:
- Expected while a higher tier needs the capacity. Demand records (`#demand#…` items) show who is waiting
- Raise the cluster's tier or `priorityCeilingPercent`, or enable `borrowIdleCapacity`

### Issue: Borrowed overlays keep disappearing
**Symptom**: decision reason `yielded_to_higher_priority`; `success_borrowed` followed by deletions
**Cause**: a higher-tier cluster was denied capacity and recorded demand; borrowers give capacity back
**Fix**:
- Expected behavior. If the higher tier can never actually use it (for example a `medium` cluster at its
  own 75% ceiling), borrowing in the band above its ceiling is still blocked: lower `demandTTL` or set
  `borrowIdleCapacity: false` on the borrowers to stop the churn

### Issue: `Failed to renew capacity claim` with "no active capacity claim held"
**Cause**: the claim expired before renewal (DynamoDB unreachable for longer than `claimTTL`, clock skew,
or the claim was released)
**Fix**: none needed if transient; the next reconcile re-claims if capacity allows, otherwise removes the
overlay. If frequent, check DynamoDB connectivity and clock sync, and keep `claimTTL` ≥ 2× `renewalInterval`

### Issue: `Failed to claim capacity` / `veneer_coordination_errors_total{reason="claim_failed"}`
**Cause**: DynamoDB errors (table missing, wrong region, IAM), or "too much contention" after 10 lost races
**Fix**:
- Verify the table: `aws dynamodb describe-table --table-name veneer-capacity-coordination --region us-west-2`
- Check `coordination.dynamodb.region` matches the table's region
- Verify IAM includes `dynamodb:Scan` (required since admission uses a consistent scan):
  `aws dynamodb scan --table-name veneer-capacity-coordination --max-items 1`
- While this persists, clusters fail closed and do not create Compute SP overlays

### Issue: Claims expiring too fast
**Symptom**: overlays deleted unexpectedly
**Cause**: renewals not landing within `claimTTL`
**Fix**: ensure `claimTTL > renewalInterval` (enforced; default 10m > 5m) and check `renew_failed` errors

---

## Performance Characteristics

### DynamoDB operations per cluster, per reconcile (every 5 min)

| Situation | Operations |
|-----------|-----------|
| Overlay not wanted | none |
| Holds an own-share claim | 1 GetItem (`GetMyClaim`) |
| Holds a borrowed claim | 1 GetItem + 1 consistent Scan (`HigherPriorityDemand`) |
| Wants capacity, no claim | 1 GetItem + per attempt: 1 GetItem (lock) + 1 consistent Scan + 1 `TransactWriteItems` (3 items) |
| …and is denied | the above minus the transaction, plus 1 PutItem (demand record) |

Plus 1 UpdateItem per `renewalInterval` while an overlay exists, and 1 DeleteItem when one is removed.
Contended claims retry the read+transaction (up to 10 attempts, jittered backoff under ~1s total).

### Load and cost
- A Scan reads the **whole table** regardless of the filter. The table holds one claim and at most one
  demand per cluster per capacity type, plus one lock per capacity type, so it stays a few KB and each
  consistent scan costs roughly 1 read unit.
- 7 clusters: on the order of a few hundred reads and under a hundred writes per hour
  (transactional writes cost 2× write units). With on-demand billing this is well under $1/month.
- Cost grows linearly with clusters × capacity types; it is not a concern below hundreds of clusters.

### Latency
- A claim is 3 sequential calls (GetItem, Scan, transaction): typically tens of ms in-region.
- Contention adds jittered backoff (10–20ms × attempt).
- Negligible compared with the 5 minute reconcile interval.

---

## Future Enhancements

### Proportional Claims (Priority: Medium)
Replace fixed $50 claims with proportional:
```go
claimAmount := totalRemaining * 0.15  // Each cluster claims 15%
```

### Guaranteed Shares and Preemption (Priority: Low)
Priority tiers and borrowing (implemented) reserve headroom per tier. Not yet covered:
- Per-cluster guaranteed shares (e.g. `prod-cluster-1` always gets 30%)
- Preempting a lower tier's *own-share* claim for a higher tier (today only borrowed claims are given back)
- Demand that blocks only the band the waiting cluster could actually use

### Active Claim Cleanup (Priority: Low)
Background goroutine to delete expired claims:
```go
// Current: TTL deletes within 48 hours
// Enhancement: Active cleanup every 5 minutes
```

### Multi-Region Support (Priority: Low)
DynamoDB Global Tables for cross-region coordination

---

## References

- **GitHub Issue**: https://github.com/Nextdoor/veneer/issues/212
- **Plan Document**: `/Users/ugur/.claude/plans/wise-wobbling-wind.md`
- **AWS SDK v2 Docs**: https://aws.github.io/aws-sdk-go-v2/docs/
- **DynamoDB Conditional Writes**: https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Expressions.ConditionExpressions.html

---

## Implementation Checklist

- [x] Configuration schema with validation
- [x] Coordinator interface, no-op and DynamoDB implementations
- [x] Capacity-bounded transactional admission (no over-commit under concurrency)
- [x] Reconciler integration (claim, keep held claim, renew, release after delete)
- [x] Priority tiers with ceilings
- [x] Borrowing idle headroom with demand records and giveback
- [x] Coordination metrics and decision reasons
- [x] Example configuration and documentation
- [x] Unit tests
- [x] Integration tests (DynamoDB Local, simulated multi-cluster)
- [ ] DynamoDB table creation (per environment)
- [ ] Deployment to clusters
- [ ] E2E testing on real clusters
- [ ] Production monitoring and alert tuning
