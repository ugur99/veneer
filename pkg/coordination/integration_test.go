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

//go:build integration
// +build integration

package coordination_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	aws_config "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nextdoor/veneer/pkg/coordination"
)

const (
	// testTableName is the DynamoDB table name for integration tests.
	// This table should be created in DynamoDB Local before running tests.
	testTableName = "veneer-coordination-test"

	// DynamoDB Local endpoint (default: http://localhost:8000)
	dynamoDBLocalEndpoint = "http://localhost:8000"
)

// newTestDynamoDBClient creates a DynamoDB client for table setup.
// Points to DynamoDB Local.
func newTestDynamoDBClient(t *testing.T) *dynamodb.Client {
	t.Helper()

	// Check if DynamoDB Local endpoint is set via environment variable
	endpoint := os.Getenv("DYNAMODB_ENDPOINT")
	if endpoint == "" {
		endpoint = dynamoDBLocalEndpoint
	}

	// Create AWS config
	ctx := context.Background()
	cfg, err := aws_config.LoadDefaultConfig(ctx, aws_config.WithRegion("us-west-2"))
	require.NoError(t, err, "failed to load AWS config")

	// Create client with custom endpoint
	client := dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) {
		o.BaseEndpoint = aws.String(endpoint)
	})

	return client
}

// setupDynamoDBTable creates the test DynamoDB table if it doesn't exist.
// This requires DynamoDB Local to be running on localhost:8000.
//
// To run these tests:
//  1. Start DynamoDB Local: docker run -p 8000:8000 amazon/dynamodb-local
//  2. Run tests: go test -tags=integration ./pkg/coordination/...
func setupDynamoDBTable(t *testing.T, client *dynamodb.Client) {
	t.Helper()
	ctx := context.Background()

	// Check if table exists
	_, err := client.DescribeTable(ctx, &dynamodb.DescribeTableInput{
		TableName: aws.String(testTableName),
	})

	if err == nil {
		// Table exists, delete it for a clean slate
		_, err = client.DeleteTable(ctx, &dynamodb.DeleteTableInput{
			TableName: aws.String(testTableName),
		})
		require.NoError(t, err, "failed to delete existing test table")

		// Wait for table to be deleted
		waiter := dynamodb.NewTableNotExistsWaiter(client)
		err = waiter.Wait(ctx, &dynamodb.DescribeTableInput{
			TableName: aws.String(testTableName),
		}, 30*time.Second)
		require.NoError(t, err, "failed waiting for table deletion")
	}

	// Create table
	_, err = client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName: aws.String(testTableName),
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("ClusterID"), KeyType: types.KeyTypeHash},
			{AttributeName: aws.String("CapacityType"), KeyType: types.KeyTypeRange},
		},
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("ClusterID"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("CapacityType"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("ClaimTimestamp"), AttributeType: types.ScalarAttributeTypeN},
		},
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{
			{
				IndexName: aws.String("CapacityTypeIndex"),
				KeySchema: []types.KeySchemaElement{
					{AttributeName: aws.String("CapacityType"), KeyType: types.KeyTypeHash},
					{AttributeName: aws.String("ClaimTimestamp"), KeyType: types.KeyTypeRange},
				},
				Projection: &types.Projection{
					ProjectionType: types.ProjectionTypeAll,
				},
				ProvisionedThroughput: &types.ProvisionedThroughput{
					ReadCapacityUnits:  aws.Int64(5),
					WriteCapacityUnits: aws.Int64(5),
				},
			},
		},
		BillingMode: types.BillingModeProvisioned,
		ProvisionedThroughput: &types.ProvisionedThroughput{
			ReadCapacityUnits:  aws.Int64(5),
			WriteCapacityUnits: aws.Int64(5),
		},
	})
	require.NoError(t, err, "failed to create test table")

	// Wait for table to be active
	waiter := dynamodb.NewTableExistsWaiter(client)
	err = waiter.Wait(ctx, &dynamodb.DescribeTableInput{
		TableName: aws.String(testTableName),
	}, 30*time.Second)
	require.NoError(t, err, "failed waiting for table creation")
}

// newTestCoordinator creates a DynamoDB coordinator for testing.
// Requires DynamoDB Local to be running on localhost:8000.
func newTestCoordinator(t *testing.T, clusterID string) *coordination.DynamoDBCoordinator {
	t.Helper()

	// Check if DynamoDB Local endpoint is set via environment variable
	endpoint := os.Getenv("DYNAMODB_ENDPOINT")
	if endpoint == "" {
		endpoint = dynamoDBLocalEndpoint
	}

	coord, err := coordination.NewDynamoDBCoordinator(coordination.DynamoDBConfig{
		TableName: testTableName,
		Region:    "us-west-2", // Region doesn't matter for DynamoDB Local
		ClusterID: clusterID,
		ClaimTTL:  10 * time.Minute,
		Endpoint:  endpoint, // Point to DynamoDB Local
	})
	require.NoError(t, err, "failed to create coordinator")

	// Setup table (this is safe to call multiple times)
	// Note: In real usage, we'd setup the table once, but for tests we do it per-test
	// to ensure clean state. The setupDynamoDBTable helper handles this.

	return coord
}

// TestIntegration_SingleClusterClaim tests a single cluster claiming capacity.
func TestIntegration_SingleClusterClaim(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	// Setup DynamoDB table
	client := newTestDynamoDBClient(t)
	setupDynamoDBTable(t, client)

	coord := newTestCoordinator(t, "cluster-1")
	defer coord.Close()

	ctx := context.Background()

	// Claim capacity
	result, err := coord.TryClaim(ctx, coordination.ClaimRequest{
		ClusterID:         "cluster-1",
		CapacityType:      "compute-savings-plan",
		RequestedAmount:   50.0,
		AvailableCapacity: 100.0,
		OverlayName:       "cost-aware-compute-sp",
		ExpiresAt:         time.Now().Add(10 * time.Minute),
	})

	require.NoError(t, err, "claim should succeed")
	assert.True(t, result.Claimed, "capacity should be claimed")
	assert.Equal(t, 50.0, result.Amount, "claimed amount should match requested")
	assert.Equal(t, 50.0, result.TotalClaimed, "total claimed should include this claim")

	// Verify GetMyClaim returns the claim
	claim, err := coord.GetMyClaim(ctx, "cluster-1", "compute-savings-plan")
	require.NoError(t, err)
	require.NotNil(t, claim)
	assert.Equal(t, "cluster-1", claim.ClusterID)
	assert.Equal(t, "compute-savings-plan", claim.CapacityType)
	assert.Equal(t, 50.0, claim.Amount)
	assert.Equal(t, "cost-aware-compute-sp", claim.OverlayName)

	// Verify GetTotalClaimed returns correct total
	total, err := coord.GetTotalClaimed(ctx, "compute-savings-plan")
	require.NoError(t, err)
	assert.Equal(t, 50.0, total)

	// Try to claim again (should fail - claim already exists)
	result2, err := coord.TryClaim(ctx, coordination.ClaimRequest{
		ClusterID:         "cluster-1",
		CapacityType:      "compute-savings-plan",
		RequestedAmount:   50.0,
		AvailableCapacity: 100.0,
		OverlayName:       "cost-aware-compute-sp",
		ExpiresAt:         time.Now().Add(10 * time.Minute),
	})

	require.NoError(t, err)
	assert.False(t, result2.Claimed, "duplicate claim should be denied")
	assert.Equal(t, 0.0, result2.Amount)
	assert.Contains(t, result2.Reason, "already exists")

	// Release claim
	err = coord.ReleaseClaim(ctx, "cluster-1", "compute-savings-plan")
	require.NoError(t, err)

	// Verify claim is gone
	claim, err = coord.GetMyClaim(ctx, "cluster-1", "compute-savings-plan")
	require.NoError(t, err)
	assert.Nil(t, claim, "claim should be released")

	// Verify total is now 0
	total, err = coord.GetTotalClaimed(ctx, "compute-savings-plan")
	require.NoError(t, err)
	assert.Equal(t, 0.0, total)
}

// TestIntegration_MultiClusterCoordination tests multiple clusters coordinating claims.
// This simulates the real-world scenario where 7 clusters compete for capacity.
func TestIntegration_MultiClusterCoordination(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	// Setup DynamoDB table
	client := newTestDynamoDBClient(t)
	setupDynamoDBTable(t, client)

	ctx := context.Background()

	// Create 7 clusters
	clusters := make([]*coordination.DynamoDBCoordinator, 7)
	for i := 0; i < 7; i++ {
		clusterID := fmt.Sprintf("cluster-%d", i+1)
		clusters[i] = newTestCoordinator(t, clusterID)
		defer clusters[i].Close()
	}

	// All clusters try to claim $50/hour from $100/hour remaining
	// Only 2 should succeed
	results := make([]*coordination.ClaimResult, 7)
	for i, coord := range clusters {
		clusterID := fmt.Sprintf("cluster-%d", i+1)
		result, err := coord.TryClaim(ctx, coordination.ClaimRequest{
			ClusterID:         clusterID,
			CapacityType:      "compute-savings-plan",
			RequestedAmount:   50.0,
			AvailableCapacity: 100.0,
			OverlayName:       fmt.Sprintf("cost-aware-compute-sp-%d", i+1),
			ExpiresAt:         time.Now().Add(10 * time.Minute),
		})
		require.NoError(t, err)
		results[i] = result
	}

	// Count successful claims
	successCount := 0
	for _, result := range results {
		if result.Claimed {
			successCount++
		}
	}

	// Only 2 x $50 fit in $100/hour; the other 5 must be denied for capacity.
	assert.Equal(t, 2, successCount, "exactly 2 clusters should fit in $100/hour")
	for _, result := range results {
		if !result.Claimed {
			assert.Contains(t, result.Reason, "insufficient capacity")
		}
	}

	// Verify total claimed never exceeds available capacity
	total, err := clusters[0].GetTotalClaimed(ctx, "compute-savings-plan")
	require.NoError(t, err)
	assert.Equal(t, 100.0, total, "total claimed should be 2 * $50/hour")

	// Clean up: release all claims
	for i, coord := range clusters {
		clusterID := fmt.Sprintf("cluster-%d", i+1)
		err := coord.ReleaseClaim(ctx, clusterID, "compute-savings-plan")
		require.NoError(t, err)
	}

	// Verify total is back to 0
	total, err = clusters[0].GetTotalClaimed(ctx, "compute-savings-plan")
	require.NoError(t, err)
	assert.Equal(t, 0.0, total)
}

// TestIntegration_ClaimRenewal tests claim renewal to prevent expiration.
func TestIntegration_ClaimRenewal(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	// Setup DynamoDB table
	client := newTestDynamoDBClient(t)
	setupDynamoDBTable(t, client)

	coord := newTestCoordinator(t, "cluster-1")
	defer coord.Close()

	ctx := context.Background()

	// Claim capacity with short TTL for testing
	expiresAt := time.Now().Add(2 * time.Minute)
	result, err := coord.TryClaim(ctx, coordination.ClaimRequest{
		ClusterID:         "cluster-1",
		CapacityType:      "compute-savings-plan",
		RequestedAmount:   50.0,
		AvailableCapacity: 100.0,
		OverlayName:       "cost-aware-compute-sp",
		ExpiresAt:         expiresAt,
	})

	require.NoError(t, err)
	assert.True(t, result.Claimed)

	// Get initial claim
	claim1, err := coord.GetMyClaim(ctx, "cluster-1", "compute-savings-plan")
	require.NoError(t, err)
	require.NotNil(t, claim1)
	initialExpiresAt := claim1.ExpiresAt

	// Wait a moment
	time.Sleep(100 * time.Millisecond)

	// Renew claim
	err = coord.RenewClaim(ctx, "cluster-1", "compute-savings-plan")
	require.NoError(t, err)

	// Get claim again and verify ExpiresAt was updated
	claim2, err := coord.GetMyClaim(ctx, "cluster-1", "compute-savings-plan")
	require.NoError(t, err)
	require.NotNil(t, claim2)

	assert.True(t, claim2.ExpiresAt.After(initialExpiresAt),
		"renewed claim should have later expiration time")

	// Clean up
	err = coord.ReleaseClaim(ctx, "cluster-1", "compute-savings-plan")
	require.NoError(t, err)
}

// TestIntegration_ExpiredClaims tests that expired claims are filtered from totals.
func TestIntegration_ExpiredClaims(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	// Setup DynamoDB table
	client := newTestDynamoDBClient(t)
	setupDynamoDBTable(t, client)

	coord := newTestCoordinator(t, "cluster-1")
	defer coord.Close()

	ctx := context.Background()

	// Create a claim that expires in 2 seconds
	result, err := coord.TryClaim(ctx, coordination.ClaimRequest{
		ClusterID:         "cluster-1",
		CapacityType:      "compute-savings-plan",
		RequestedAmount:   50.0,
		AvailableCapacity: 100.0,
		OverlayName:       "cost-aware-compute-sp",
		ExpiresAt:         time.Now().Add(2 * time.Second),
	})

	require.NoError(t, err)
	assert.True(t, result.Claimed)

	// Verify total includes the claim
	total1, err := coord.GetTotalClaimed(ctx, "compute-savings-plan")
	require.NoError(t, err)
	assert.Equal(t, 50.0, total1)

	// Wait for claim to expire
	time.Sleep(3 * time.Second)

	// Verify total no longer includes expired claim
	total2, err := coord.GetTotalClaimed(ctx, "compute-savings-plan")
	require.NoError(t, err)
	assert.Equal(t, 0.0, total2, "expired claim should not be counted in total")

	// Note: The claim still exists in DynamoDB (TTL deletion is eventual),
	// but GetTotalClaimed filters it out based on ExpiresAt timestamp.
}

// TestIntegration_MultipleCapacityTypes tests claims across different capacity types.
func TestIntegration_MultipleCapacityTypes(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	// Setup DynamoDB table
	client := newTestDynamoDBClient(t)
	setupDynamoDBTable(t, client)

	coord := newTestCoordinator(t, "cluster-1")
	defer coord.Close()

	ctx := context.Background()

	// Claim different capacity types
	capacityTypes := []string{
		"compute-savings-plan",
		"ec2-instance-savings-plan:m5:us-west-2",
		"ec2-instance-savings-plan:c5:us-east-1",
	}

	for _, capacityType := range capacityTypes {
		result, err := coord.TryClaim(ctx, coordination.ClaimRequest{
			ClusterID:         "cluster-1",
			CapacityType:      capacityType,
			RequestedAmount:   30.0,
			AvailableCapacity: 100.0,
			OverlayName:       fmt.Sprintf("overlay-%s", capacityType),
			ExpiresAt:         time.Now().Add(10 * time.Minute),
		})
		require.NoError(t, err)
		assert.True(t, result.Claimed, "claim for %s should succeed", capacityType)
	}

	// Verify each capacity type has correct total
	for _, capacityType := range capacityTypes {
		total, err := coord.GetTotalClaimed(ctx, capacityType)
		require.NoError(t, err)
		assert.Equal(t, 30.0, total, "total for %s should be 30.0", capacityType)
	}

	// Clean up all claims
	for _, capacityType := range capacityTypes {
		err := coord.ReleaseClaim(ctx, "cluster-1", capacityType)
		require.NoError(t, err)
	}
}

// TestIntegration_IdempotentRelease tests that releasing non-existent claims is safe.
func TestIntegration_IdempotentRelease(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	// Setup DynamoDB table
	client := newTestDynamoDBClient(t)
	setupDynamoDBTable(t, client)

	coord := newTestCoordinator(t, "cluster-1")
	defer coord.Close()

	ctx := context.Background()

	// Release a claim that doesn't exist (should not error)
	err := coord.ReleaseClaim(ctx, "cluster-1", "compute-savings-plan")
	assert.NoError(t, err, "releasing non-existent claim should be idempotent")

	// Release again (still should not error)
	err = coord.ReleaseClaim(ctx, "cluster-1", "compute-savings-plan")
	assert.NoError(t, err, "multiple releases should be safe")
}
