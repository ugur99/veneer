// Copyright 2025 Nextdoor, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package coordination

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/sts"
)

const (
	// DynamoDB attribute names
	attrClusterID      = "ClusterID"
	attrCapacityType   = "CapacityType"
	attrClaimedAmount  = "ClaimedAmount"
	attrClaimTimestamp = "ClaimTimestamp"
	attrExpiresAt      = "ExpiresAt"
	attrOverlayName    = "OverlayName"
	attrClusterRegion  = "ClusterRegion"

	attrLockVersion = "LockVersion"
	attrPriority    = "Priority"
	attrBorrowed    = "Borrowed"
	attrDemandCeil  = "DemandCeiling"

	// DynamoDB GSI name for querying all claims by capacity type
	gsiCapacityTypeIndex = "CapacityTypeIndex"

	// lockClusterID is the partition key of the per-capacity-type lock item that
	// serializes claims. Cluster IDs are validated as DNS-1123 labels, which
	// cannot contain '#', so it can never collide with a real cluster. The lock
	// item has no ClaimTimestamp, so it is absent from the sparse GSI.
	lockClusterID = "#lock"

	// demandKeyPrefix prefixes the partition key of demand records
	// ("#demand#<clusterID>"). Like the lock item, demand records have no
	// ClaimTimestamp, so they never count as claims or appear in the GSI.
	demandKeyPrefix = "#demand#"

	// maxClaimAttempts bounds optimistic retries when clusters claim concurrently.
	maxClaimAttempts = 10

	// capacityTolerance absorbs float rounding when claims exactly fill capacity
	// (e.g. two $50.00 claims against $100.00).
	capacityTolerance = 1e-6
)

// DynamoDBConfig contains configuration for the DynamoDB coordinator.
type DynamoDBConfig struct {
	// TableName is the DynamoDB table name.
	TableName string

	// Region is the AWS region where the DynamoDB table exists.
	Region string

	// RoleArn is the IAM role to assume for cross-account access.
	// Optional: if empty, uses default credentials.
	RoleArn string

	// ClusterID uniquely identifies this cluster.
	ClusterID string

	// ClaimTTL is how long claims remain valid.
	ClaimTTL time.Duration

	// DemandTTL is how long a denied cluster's demand blocks lower-priority
	// borrowing. Zero defaults to ClaimTTL.
	DemandTTL time.Duration

	// Endpoint is a custom DynamoDB endpoint (for testing with DynamoDB Local).
	// Optional: if empty, uses the default AWS DynamoDB endpoint.
	// Example: "http://localhost:8000" for DynamoDB Local
	Endpoint string
}

// DynamoDBCoordinator implements the Coordinator interface using AWS DynamoDB.
//
// Uses atomic conditional writes (PutItem with attribute_not_exists) to prevent
// race conditions when multiple clusters simultaneously claim capacity.
//
// Claims automatically expire via DynamoDB TTL to handle cluster failures.
type DynamoDBCoordinator struct {
	client    *dynamodb.Client
	tableName string
	clusterID string
	claimTTL  time.Duration
	demandTTL time.Duration
}

// NewDynamoDBCoordinator creates a new DynamoDB-backed coordinator.
//
// If RoleArn is specified, assumes that role for cross-account DynamoDB access.
// Otherwise, uses the default AWS credentials from the environment.
func NewDynamoDBCoordinator(cfg DynamoDBConfig) (*DynamoDBCoordinator, error) {
	ctx := context.Background()

	// Load AWS config
	awsCfg, err := config.LoadDefaultConfig(ctx, config.WithRegion(cfg.Region))
	if err != nil {
		return nil, fmt.Errorf("failed to load AWS config: %w", err)
	}

	// Assume role if specified (for cross-account access)
	if cfg.RoleArn != "" {
		stsClient := sts.NewFromConfig(awsCfg)
		creds := stscreds.NewAssumeRoleProvider(stsClient, cfg.RoleArn)
		awsCfg.Credentials = aws.NewCredentialsCache(creds)
	}

	// Create DynamoDB client with optional custom endpoint
	var client *dynamodb.Client
	if cfg.Endpoint != "" {
		client = dynamodb.NewFromConfig(awsCfg, func(o *dynamodb.Options) {
			o.BaseEndpoint = aws.String(cfg.Endpoint)
		})
	} else {
		client = dynamodb.NewFromConfig(awsCfg)
	}

	demandTTL := cfg.DemandTTL
	if demandTTL == 0 {
		demandTTL = cfg.ClaimTTL
	}

	return &DynamoDBCoordinator{
		client:    client,
		tableName: cfg.TableName,
		clusterID: cfg.ClusterID,
		claimTTL:  cfg.ClaimTTL,
		demandTTL: demandTTL,
	}, nil
}

// TryClaim atomically claims capacity if it fits within req.AvailableCapacity.
//
// Correctness relies on serializing every claim for a capacity type through a
// version counter on a dedicated lock item:
//  1. Read the lock version V (strongly consistent).
//  2. Scan the active claims for the capacity type (strongly consistent; the
//     CapacityTypeIndex GSI is only eventually consistent, so it cannot be used
//     for an admission decision).
//  3. Deny if this cluster already holds an active claim, or if the active
//     total plus the request would exceed the available capacity.
//  4. Above the priority ceiling, deny unless borrowing is allowed and no
//     cluster with a higher ceiling has an active demand record; otherwise
//     admit the claim as borrowed.
//  5. In one transaction, bump the lock version from V to V+1, write the claim,
//     and delete this cluster's own demand record.
//
// Capacity denials write a demand record so lower-priority borrowers know to
// give capacity back. Demand records are not serialized by the lock: one that
// lands just after a borrower's snapshot only delays giveback by a reconcile,
// and never affects the AvailableCapacity guarantee.
//
// Two clusters that read the same V cannot both commit step 4, so any claim the
// loser's scan missed forces it to retry with a fresh view. Releases and
// renewals do not take the lock: releasing only frees capacity, and RenewClaim
// refuses to extend a claim that has already expired, so neither can make a
// committed admission decision unsafe.
func (c *DynamoDBCoordinator) TryClaim(ctx context.Context, req ClaimRequest) (*ClaimResult, error) {
	for attempt := 1; ; attempt++ {
		result, retry, err := c.tryClaimOnce(ctx, req)
		if err != nil {
			return nil, err
		}
		if !retry {
			if result.DeniedBy == DenialInsufficientCapacity || result.DeniedBy == DenialPriorityCeiling {
				// Tell lower-priority borrowers this cluster wants capacity. The
				// demander retries every reconcile, refreshing the record.
				if err := c.recordDemand(ctx, req); err != nil {
					return nil, err
				}
			}
			return result, nil
		}
		if attempt == maxClaimAttempts {
			return nil, fmt.Errorf("failed to claim capacity after %d attempts: too much contention", attempt)
		}

		// Jittered linear backoff keeps clusters that collided from colliding again
		// in lockstep. Worst case across all attempts is well under a second.
		backoff := time.Duration(attempt)*10*time.Millisecond +
			time.Duration(rand.Int63n(int64(10*time.Millisecond)))
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(backoff):
		}
	}
}

// tryClaimOnce performs one optimistic claim attempt. retry is true when the
// transaction lost a race and the caller should try again with fresh state.
func (c *DynamoDBCoordinator) tryClaimOnce(ctx context.Context, req ClaimRequest) (_ *ClaimResult, retry bool, _ error) {
	version, lockExists, err := c.readLockVersion(ctx, req.CapacityType)
	if err != nil {
		return nil, false, err
	}

	now := time.Now()
	snapshot, err := c.readPool(ctx, req.CapacityType, now)
	if err != nil {
		return nil, false, err
	}
	totalClaimed := snapshot.totalClaimed()

	if _, held := snapshot.claims[req.ClusterID]; held {
		return &ClaimResult{
			TotalClaimed: totalClaimed,
			DeniedBy:     DenialAlreadyHeld,
			Reason:       "claim already exists for this cluster",
		}, false, nil
	}

	if totalClaimed+req.RequestedAmount > req.AvailableCapacity+capacityTolerance {
		return &ClaimResult{
			TotalClaimed: totalClaimed,
			DeniedBy:     DenialInsufficientCapacity,
			Reason: fmt.Sprintf("insufficient capacity (requested $%.2f/hour, $%.2f/hour of $%.2f/hour already claimed)",
				req.RequestedAmount, totalClaimed, req.AvailableCapacity),
		}, false, nil
	}

	// The ceiling is checked against the same snapshot and committed by the same
	// transaction as the capacity check, so it holds under concurrency too.
	// Above the ceiling, the claim may still borrow idle headroom if no cluster
	// with a higher ceiling has recently been denied. Borrowing never bypasses
	// the AvailableCapacity check above.
	borrowed := false
	if ceilingPercent := effectiveCeilingPercent(req.CapacityCeilingPercent); ceilingPercent < 100 {
		ceiling := req.AvailableCapacity * ceilingPercent / 100
		if totalClaimed+req.RequestedAmount > ceiling+capacityTolerance {
			demanded := snapshot.higherDemand(ceilingPercent, req.ClusterID)
			if !req.AllowBorrowing || demanded {
				reason := fmt.Sprintf("capacity reserved for higher-priority clusters "+
					"(priority %s, ceiling %g%% = $%.2f/hour, $%.2f/hour already claimed, requested $%.2f/hour)",
					priorityOrDefault(req.Priority), ceilingPercent, ceiling, totalClaimed, req.RequestedAmount)
				if req.AllowBorrowing {
					reason += "; not borrowing because a higher-priority cluster is waiting"
				}
				return &ClaimResult{
					TotalClaimed: totalClaimed,
					DeniedBy:     DenialPriorityCeiling,
					Reason:       reason,
				}, false, nil
			}
			borrowed = true
		}
	}

	lockUpdate := &types.Update{
		TableName:                aws.String(c.tableName),
		Key:                      lockKey(req.CapacityType),
		UpdateExpression:         aws.String("SET #v = :next"),
		ExpressionAttributeNames: map[string]string{"#v": attrLockVersion},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":next": &types.AttributeValueMemberN{Value: strconv.FormatInt(version+1, 10)},
		},
	}
	if lockExists {
		lockUpdate.ConditionExpression = aws.String("#v = :cur")
		lockUpdate.ExpressionAttributeValues[":cur"] = &types.AttributeValueMemberN{Value: strconv.FormatInt(version, 10)}
	} else {
		lockUpdate.ConditionExpression = aws.String("attribute_not_exists(#v)")
	}

	item := map[string]types.AttributeValue{
		attrClusterID:      &types.AttributeValueMemberS{Value: req.ClusterID},
		attrCapacityType:   &types.AttributeValueMemberS{Value: req.CapacityType},
		attrClaimedAmount:  &types.AttributeValueMemberN{Value: fmt.Sprintf("%.2f", req.RequestedAmount)},
		attrClaimTimestamp: &types.AttributeValueMemberN{Value: strconv.FormatInt(now.Unix(), 10)},
		attrExpiresAt:      &types.AttributeValueMemberN{Value: strconv.FormatInt(req.ExpiresAt.Unix(), 10)},
		attrOverlayName:    &types.AttributeValueMemberS{Value: req.OverlayName},
	}
	if req.Priority != "" {
		item[attrPriority] = &types.AttributeValueMemberS{Value: req.Priority}
	}
	if borrowed {
		item[attrBorrowed] = &types.AttributeValueMemberBOOL{Value: true}
	}

	_, err = c.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: []types.TransactWriteItem{
			{Update: lockUpdate},
			{Put: &types.Put{
				TableName: aws.String(c.tableName),
				Item:      item,
				// An expired claim left behind by this cluster (e.g. after a crash)
				// may be overwritten; an active one may not.
				ConditionExpression:      aws.String("attribute_not_exists(#cid) OR #exp < :now"),
				ExpressionAttributeNames: map[string]string{"#cid": attrClusterID, "#exp": attrExpiresAt},
				ExpressionAttributeValues: map[string]types.AttributeValue{
					":now": &types.AttributeValueMemberN{Value: strconv.FormatInt(now.Unix(), 10)},
				},
			}},
			// This cluster's wait is over: stop blocking lower-tier borrowing.
			// Deleting a missing item is a no-op, so this never cancels the transaction.
			{Delete: &types.Delete{
				TableName: aws.String(c.tableName),
				Key:       demandKey(req.ClusterID, req.CapacityType),
			}},
		},
	})
	if err != nil {
		// Any cancellation (lock version moved, concurrent transaction, or this
		// cluster's claim appearing concurrently) means our view is stale. The
		// next attempt re-reads state and reaches the right answer.
		var canceled *types.TransactionCanceledException
		if errors.As(err, &canceled) {
			return nil, true, nil
		}
		return nil, false, fmt.Errorf("failed to put claim: %w", err)
	}

	reason := "claim succeeded"
	if borrowed {
		reason = "claim succeeded using borrowed headroom from higher priority tiers"
	}
	return &ClaimResult{
		Claimed:      true,
		Amount:       req.RequestedAmount,
		TotalClaimed: totalClaimed + req.RequestedAmount,
		Borrowed:     borrowed,
		Reason:       reason,
	}, false, nil
}

// effectiveCeilingPercent treats an unset (zero) ceiling as 100%: no priority
// restriction beyond the hard capacity limit.
func effectiveCeilingPercent(p float64) float64 {
	if p <= 0 || p > 100 {
		return 100
	}
	return p
}

func priorityOrDefault(p string) string {
	if p == "" {
		return "unspecified"
	}
	return p
}

// readLockVersion returns the current lock version for a capacity type.
func (c *DynamoDBCoordinator) readLockVersion(ctx context.Context, capacityType string) (version int64, exists bool, _ error) {
	out, err := c.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:      aws.String(c.tableName),
		Key:            lockKey(capacityType),
		ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		return 0, false, fmt.Errorf("failed to read claim lock: %w", err)
	}
	attr, ok := out.Item[attrLockVersion].(*types.AttributeValueMemberN)
	if !ok {
		return 0, false, nil
	}
	version, err = strconv.ParseInt(attr.Value, 10, 64)
	if err != nil {
		return 0, false, fmt.Errorf("invalid claim lock version %q: %w", attr.Value, err)
	}
	return version, true, nil
}

// pool is a strongly consistent view of one capacity type: active claims
// (ClusterID -> amount) and active demand records.
type pool struct {
	claims  map[string]float64
	demands []demand
}

// demand records that a cluster was recently denied capacity. Its ceiling is
// its rank: borrowers with a lower ceiling must give way to it.
type demand struct {
	clusterID      string
	ceilingPercent float64
}

func (p pool) totalClaimed() float64 {
	var total float64
	for _, amount := range p.claims {
		total += amount
	}
	return total
}

// higherDemand reports whether another cluster with a ceiling above
// ceilingPercent is waiting for capacity.
func (p pool) higherDemand(ceilingPercent float64, self string) bool {
	for _, d := range p.demands {
		if d.clusterID != self && d.ceilingPercent > ceilingPercent {
			return true
		}
	}
	return false
}

// readPool scans all items for a capacity type with a strongly consistent read
// and classifies them. The table holds one claim per cluster plus at most one
// demand per cluster and one lock item per capacity type, so the scan stays small.
func (c *DynamoDBCoordinator) readPool(ctx context.Context, capacityType string, now time.Time) (pool, error) {
	p := pool{claims: make(map[string]float64)}
	var startKey map[string]types.AttributeValue
	for {
		out, err := c.client.Scan(ctx, &dynamodb.ScanInput{
			TableName:                aws.String(c.tableName),
			ConsistentRead:           aws.Bool(true),
			FilterExpression:         aws.String("#ct = :ct"),
			ExpressionAttributeNames: map[string]string{"#ct": attrCapacityType},
			ExpressionAttributeValues: map[string]types.AttributeValue{
				":ct": &types.AttributeValueMemberS{Value: capacityType},
			},
			ExclusiveStartKey: startKey,
		})
		if err != nil {
			return pool{}, fmt.Errorf("failed to scan claims: %w", err)
		}
		for _, item := range out.Items {
			if err := p.add(item, now); err != nil {
				return pool{}, err
			}
		}
		if len(out.LastEvaluatedKey) == 0 {
			return p, nil
		}
		startKey = out.LastEvaluatedKey
	}
}

func (p *pool) add(item map[string]types.AttributeValue, now time.Time) error {
	id, _ := item[attrClusterID].(*types.AttributeValueMemberS)
	if id == nil || id.Value == lockClusterID || claimExpired(item, now) {
		return nil
	}

	if cluster, ok := strings.CutPrefix(id.Value, demandKeyPrefix); ok {
		ceiling := 100.0
		if attr, ok := item[attrDemandCeil].(*types.AttributeValueMemberN); ok {
			v, err := strconv.ParseFloat(attr.Value, 64)
			if err != nil {
				return fmt.Errorf("invalid demand ceiling %q for cluster %s: %w", attr.Value, cluster, err)
			}
			ceiling = v
		}
		p.demands = append(p.demands, demand{clusterID: cluster, ceilingPercent: ceiling})
		return nil
	}

	// Claim items always carry a ClaimTimestamp.
	if _, ok := item[attrClaimTimestamp]; !ok {
		return nil
	}
	amount, _ := item[attrClaimedAmount].(*types.AttributeValueMemberN)
	if amount == nil {
		return nil
	}
	v, err := strconv.ParseFloat(amount.Value, 64)
	if err != nil {
		return fmt.Errorf("invalid claimed amount %q for cluster %s: %w", amount.Value, id.Value, err)
	}
	p.claims[id.Value] = v
	return nil
}

// recordDemand writes or refreshes this cluster's demand record.
func (c *DynamoDBCoordinator) recordDemand(ctx context.Context, req ClaimRequest) error {
	item := demandKey(req.ClusterID, req.CapacityType)
	item[attrDemandCeil] = &types.AttributeValueMemberN{
		Value: strconv.FormatFloat(effectiveCeilingPercent(req.CapacityCeilingPercent), 'f', -1, 64),
	}
	item[attrExpiresAt] = &types.AttributeValueMemberN{Value: strconv.FormatInt(time.Now().Add(c.demandTTL).Unix(), 10)}
	if req.Priority != "" {
		item[attrPriority] = &types.AttributeValueMemberS{Value: req.Priority}
	}
	if _, err := c.client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(c.tableName), Item: item}); err != nil {
		return fmt.Errorf("failed to record capacity demand: %w", err)
	}
	return nil
}

// HigherPriorityDemand reports whether a cluster with a ceiling above
// ceilingPercent is currently waiting for capacity of this type.
func (c *DynamoDBCoordinator) HigherPriorityDemand(ctx context.Context, capacityType string, ceilingPercent float64) (bool, error) {
	p, err := c.readPool(ctx, capacityType, time.Now())
	if err != nil {
		return false, err
	}
	return p.higherDemand(effectiveCeilingPercent(ceilingPercent), c.clusterID), nil
}

func demandKey(clusterID, capacityType string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		attrClusterID:    &types.AttributeValueMemberS{Value: demandKeyPrefix + clusterID},
		attrCapacityType: &types.AttributeValueMemberS{Value: capacityType},
	}
}

// claimExpired reports whether a claim item has expired. All expiry checks,
// here and in DynamoDB condition expressions, compare whole Unix seconds so
// that every code path agrees on exactly when a claim stops counting.
func claimExpired(item map[string]types.AttributeValue, now time.Time) bool {
	attr, ok := item[attrExpiresAt].(*types.AttributeValueMemberN)
	if !ok {
		return false
	}
	expiresUnix, err := strconv.ParseInt(attr.Value, 10, 64)
	if err != nil {
		return false
	}
	return expiresUnix < now.Unix()
}

func lockKey(capacityType string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		attrClusterID:    &types.AttributeValueMemberS{Value: lockClusterID},
		attrCapacityType: &types.AttributeValueMemberS{Value: capacityType},
	}
}

// RenewClaim extends the expiration timestamp of this cluster's active claim.
//
// Renewal is refused once a claim has expired: at that point another cluster
// may already have counted the capacity as free and claimed it, so reviving
// the old claim could over-commit. The caller must go through TryClaim again.
func (c *DynamoDBCoordinator) RenewClaim(ctx context.Context, clusterID, capacityType string) error {
	now := time.Now()
	newExpiresAt := now.Add(c.claimTTL).Unix()

	_, err := c.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(c.tableName),
		Key: map[string]types.AttributeValue{
			attrClusterID:    &types.AttributeValueMemberS{Value: clusterID},
			attrCapacityType: &types.AttributeValueMemberS{Value: capacityType},
		},
		UpdateExpression:         aws.String("SET #exp = :expires_at"),
		ConditionExpression:      aws.String("attribute_exists(#cid) AND #exp >= :now"),
		ExpressionAttributeNames: map[string]string{"#cid": attrClusterID, "#exp": attrExpiresAt},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":expires_at": &types.AttributeValueMemberN{Value: strconv.FormatInt(newExpiresAt, 10)},
			":now":        &types.AttributeValueMemberN{Value: strconv.FormatInt(now.Unix(), 10)},
		},
	})
	if err != nil {
		var ccf *types.ConditionalCheckFailedException
		if errors.As(err, &ccf) {
			return fmt.Errorf("cannot renew claim for %s/%s: %w", clusterID, capacityType, ErrClaimNotHeld)
		}
		return fmt.Errorf("failed to renew claim: %w", err)
	}

	return nil
}

// ReleaseClaim deletes an existing capacity claim.
//
// Called when the overlay is deleted or the cluster is shutting down.
// Idempotent: if no claim exists, this is a no-op.
func (c *DynamoDBCoordinator) ReleaseClaim(ctx context.Context, clusterID, capacityType string) error {
	_, err := c.client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName: aws.String(c.tableName),
		Key: map[string]types.AttributeValue{
			attrClusterID:    &types.AttributeValueMemberS{Value: clusterID},
			attrCapacityType: &types.AttributeValueMemberS{Value: capacityType},
		},
	})

	if err != nil {
		return fmt.Errorf("failed to release claim: %w", err)
	}

	return nil
}

// GetTotalClaimed returns the total capacity claimed by all clusters for a capacity type.
//
// Queries the CapacityTypeIndex GSI to find all claims for this capacity type,
// then sums the ClaimedAmount across all active (non-expired) claims.
//
// Expired claims (ExpiresAt < now) are automatically filtered out.
func (c *DynamoDBCoordinator) GetTotalClaimed(ctx context.Context, capacityType string) (float64, error) {
	// Query GSI to get all claims for this capacity type
	result, err := c.client.Query(ctx, &dynamodb.QueryInput{
		TableName:              aws.String(c.tableName),
		IndexName:              aws.String(gsiCapacityTypeIndex),
		KeyConditionExpression: aws.String(fmt.Sprintf("%s = :ct", attrCapacityType)),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":ct": &types.AttributeValueMemberS{Value: capacityType},
		},
	})

	if err != nil {
		return 0, fmt.Errorf("failed to query claims: %w", err)
	}

	// Sum all claimed amounts, filtering out expired claims
	var total float64
	now := time.Now()

	for _, item := range result.Items {
		if claimExpired(item, now) {
			continue
		}

		// Add claimed amount to total
		if amountAttr, ok := item[attrClaimedAmount].(*types.AttributeValueMemberN); ok {
			amount, _ := strconv.ParseFloat(amountAttr.Value, 64)
			total += amount
		}
	}

	return total, nil
}

// GetMyClaim returns this cluster's active claim for a capacity type.
//
// Returns nil if no claim exists for this cluster/capacityType.
func (c *DynamoDBCoordinator) GetMyClaim(ctx context.Context, clusterID, capacityType string) (*Claim, error) {
	result, err := c.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: aws.String(c.tableName),
		Key: map[string]types.AttributeValue{
			attrClusterID:    &types.AttributeValueMemberS{Value: clusterID},
			attrCapacityType: &types.AttributeValueMemberS{Value: capacityType},
		},
	})

	if err != nil {
		return nil, fmt.Errorf("failed to get claim: %w", err)
	}

	// No claim exists
	if result.Item == nil {
		return nil, nil
	}

	// Parse claim from DynamoDB item
	claim := &Claim{
		ClusterID:    clusterID,
		CapacityType: capacityType,
	}

	if amountAttr, ok := result.Item[attrClaimedAmount].(*types.AttributeValueMemberN); ok {
		claim.Amount, _ = strconv.ParseFloat(amountAttr.Value, 64)
	}

	if timestampAttr, ok := result.Item[attrClaimTimestamp].(*types.AttributeValueMemberN); ok {
		timestampUnix, _ := strconv.ParseInt(timestampAttr.Value, 10, 64)
		claim.Timestamp = time.Unix(timestampUnix, 0)
	}

	if expiresAtAttr, ok := result.Item[attrExpiresAt].(*types.AttributeValueMemberN); ok {
		expiresUnix, _ := strconv.ParseInt(expiresAtAttr.Value, 10, 64)
		claim.ExpiresAt = time.Unix(expiresUnix, 0)
	}

	if overlayNameAttr, ok := result.Item[attrOverlayName].(*types.AttributeValueMemberS); ok {
		claim.OverlayName = overlayNameAttr.Value
	}

	if priorityAttr, ok := result.Item[attrPriority].(*types.AttributeValueMemberS); ok {
		claim.Priority = priorityAttr.Value
	}

	if borrowedAttr, ok := result.Item[attrBorrowed].(*types.AttributeValueMemberBOOL); ok {
		claim.Borrowed = borrowedAttr.Value
	}

	return claim, nil
}

// Close releases resources.
//
// The AWS SDK v2 client doesn't require explicit cleanup, but this method
// exists for interface compliance and future extensibility.
func (c *DynamoDBCoordinator) Close() error {
	return nil
}
