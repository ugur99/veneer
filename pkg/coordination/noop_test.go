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
	"testing"
	"time"
)

// TestNoopCoordinator_TryClaim verifies that NoopCoordinator always succeeds claims.
func TestNoopCoordinator_TryClaim(t *testing.T) {
	coordinator := NewNoopCoordinator()
	ctx := context.Background()

	tests := []struct {
		name             string
		req              ClaimRequest
		wantClaimed      bool
		wantAmount       float64
		wantTotalClaimed float64
		wantReason       string
	}{
		{
			name: "claim succeeds with requested amount",
			req: ClaimRequest{
				ClusterID:       "cluster-1",
				CapacityType:    "compute-savings-plan",
				RequestedAmount: 50.0,
				OverlayName:     "cost-aware-compute-sp",
				ExpiresAt:       time.Now().Add(10 * time.Minute),
			},
			wantClaimed:      true,
			wantAmount:       50.0,
			wantTotalClaimed: 50.0,
			wantReason:       "coordination disabled, single-cluster mode",
		},
		{
			name: "claim succeeds with different amount",
			req: ClaimRequest{
				ClusterID:       "cluster-2",
				CapacityType:    "ec2-instance-savings-plan:m5:us-west-2",
				RequestedAmount: 100.0,
				OverlayName:     "cost-aware-ec2-sp-m5",
				ExpiresAt:       time.Now().Add(10 * time.Minute),
			},
			wantClaimed:      true,
			wantAmount:       100.0,
			wantTotalClaimed: 100.0,
			wantReason:       "coordination disabled, single-cluster mode",
		},
		{
			name: "claim succeeds with zero amount",
			req: ClaimRequest{
				ClusterID:       "cluster-3",
				CapacityType:    "compute-savings-plan",
				RequestedAmount: 0.0,
				OverlayName:     "test-overlay",
				ExpiresAt:       time.Now().Add(10 * time.Minute),
			},
			wantClaimed:      true,
			wantAmount:       0.0,
			wantTotalClaimed: 0.0,
			wantReason:       "coordination disabled, single-cluster mode",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := coordinator.TryClaim(ctx, tt.req)
			if err != nil {
				t.Fatalf("TryClaim() error = %v, want nil", err)
			}
			if result == nil {
				t.Fatal("TryClaim() result is nil, want non-nil")
			}
			if result.Claimed != tt.wantClaimed {
				t.Errorf("TryClaim() Claimed = %v, want %v", result.Claimed, tt.wantClaimed)
			}
			if result.Amount != tt.wantAmount {
				t.Errorf("TryClaim() Amount = %v, want %v", result.Amount, tt.wantAmount)
			}
			if result.TotalClaimed != tt.wantTotalClaimed {
				t.Errorf("TryClaim() TotalClaimed = %v, want %v", result.TotalClaimed, tt.wantTotalClaimed)
			}
			if result.Reason != tt.wantReason {
				t.Errorf("TryClaim() Reason = %q, want %q", result.Reason, tt.wantReason)
			}
		})
	}
}

// TestNoopCoordinator_RenewClaim verifies that RenewClaim is a no-op.
func TestNoopCoordinator_RenewClaim(t *testing.T) {
	coordinator := NewNoopCoordinator()
	ctx := context.Background()

	tests := []struct {
		name         string
		clusterID    string
		capacityType string
	}{
		{
			name:         "renew compute savings plan",
			clusterID:    "cluster-1",
			capacityType: "compute-savings-plan",
		},
		{
			name:         "renew ec2 instance savings plan",
			clusterID:    "cluster-2",
			capacityType: "ec2-instance-savings-plan:m5:us-west-2",
		},
		{
			name:         "renew with empty strings",
			clusterID:    "",
			capacityType: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := coordinator.RenewClaim(ctx, tt.clusterID, tt.capacityType)
			if err != nil {
				t.Errorf("RenewClaim() error = %v, want nil", err)
			}
		})
	}
}

// TestNoopCoordinator_ReleaseClaim verifies that ReleaseClaim is a no-op.
func TestNoopCoordinator_ReleaseClaim(t *testing.T) {
	coordinator := NewNoopCoordinator()
	ctx := context.Background()

	tests := []struct {
		name         string
		clusterID    string
		capacityType string
	}{
		{
			name:         "release compute savings plan",
			clusterID:    "cluster-1",
			capacityType: "compute-savings-plan",
		},
		{
			name:         "release ec2 instance savings plan",
			clusterID:    "cluster-2",
			capacityType: "ec2-instance-savings-plan:m5:us-west-2",
		},
		{
			name:         "release with empty strings",
			clusterID:    "",
			capacityType: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := coordinator.ReleaseClaim(ctx, tt.clusterID, tt.capacityType)
			if err != nil {
				t.Errorf("ReleaseClaim() error = %v, want nil", err)
			}
		})
	}
}

// TestNoopCoordinator_GetTotalClaimed verifies that GetTotalClaimed always returns 0.
func TestNoopCoordinator_GetTotalClaimed(t *testing.T) {
	coordinator := NewNoopCoordinator()
	ctx := context.Background()

	tests := []struct {
		name         string
		capacityType string
	}{
		{
			name:         "get total for compute savings plan",
			capacityType: "compute-savings-plan",
		},
		{
			name:         "get total for ec2 instance savings plan",
			capacityType: "ec2-instance-savings-plan:m5:us-west-2",
		},
		{
			name:         "get total with empty capacity type",
			capacityType: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			total, err := coordinator.GetTotalClaimed(ctx, tt.capacityType)
			if err != nil {
				t.Errorf("GetTotalClaimed() error = %v, want nil", err)
			}
			if total != 0 {
				t.Errorf("GetTotalClaimed() = %v, want 0", total)
			}
		})
	}
}

// TestNoopCoordinator_GetMyClaim verifies that GetMyClaim always returns nil.
func TestNoopCoordinator_GetMyClaim(t *testing.T) {
	coordinator := NewNoopCoordinator()
	ctx := context.Background()

	tests := []struct {
		name         string
		clusterID    string
		capacityType string
	}{
		{
			name:         "get claim for compute savings plan",
			clusterID:    "cluster-1",
			capacityType: "compute-savings-plan",
		},
		{
			name:         "get claim for ec2 instance savings plan",
			clusterID:    "cluster-2",
			capacityType: "ec2-instance-savings-plan:m5:us-west-2",
		},
		{
			name:         "get claim with empty strings",
			clusterID:    "",
			capacityType: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			claim, err := coordinator.GetMyClaim(ctx, tt.clusterID, tt.capacityType)
			if err != nil {
				t.Errorf("GetMyClaim() error = %v, want nil", err)
			}
			if claim != nil {
				t.Errorf("GetMyClaim() = %v, want nil", claim)
			}
		})
	}
}

// TestNoopCoordinator_Close verifies that Close is a no-op.
func TestNoopCoordinator_Close(t *testing.T) {
	coordinator := NewNoopCoordinator()

	err := coordinator.Close()
	if err != nil {
		t.Errorf("Close() error = %v, want nil", err)
	}
}

// TestNoopCoordinator_MultipleOperations verifies that multiple operations work correctly.
func TestNoopCoordinator_MultipleOperations(t *testing.T) {
	coordinator := NewNoopCoordinator()
	ctx := context.Background()

	// Try multiple claims
	for i := 0; i < 5; i++ {
		result, err := coordinator.TryClaim(ctx, ClaimRequest{
			ClusterID:       "cluster-1",
			CapacityType:    "compute-savings-plan",
			RequestedAmount: 50.0,
			OverlayName:     "test-overlay",
			ExpiresAt:       time.Now().Add(10 * time.Minute),
		})
		if err != nil {
			t.Fatalf("TryClaim() iteration %d error = %v, want nil", i, err)
		}
		if !result.Claimed {
			t.Errorf("TryClaim() iteration %d Claimed = false, want true", i)
		}
	}

	// Renew claim
	if err := coordinator.RenewClaim(ctx, "cluster-1", "compute-savings-plan"); err != nil {
		t.Errorf("RenewClaim() error = %v, want nil", err)
	}

	// Get total claimed (should still be 0)
	total, err := coordinator.GetTotalClaimed(ctx, "compute-savings-plan")
	if err != nil {
		t.Errorf("GetTotalClaimed() error = %v, want nil", err)
	}
	if total != 0 {
		t.Errorf("GetTotalClaimed() = %v, want 0", total)
	}

	// Release claim
	if err := coordinator.ReleaseClaim(ctx, "cluster-1", "compute-savings-plan"); err != nil {
		t.Errorf("ReleaseClaim() error = %v, want nil", err)
	}

	// Close
	if err := coordinator.Close(); err != nil {
		t.Errorf("Close() error = %v, want nil", err)
	}
}

// TestNoopCoordinator_HigherPriorityDemand verifies nothing is ever asked back
// in single-cluster mode.
func TestNoopCoordinator_HigherPriorityDemand(t *testing.T) {
	waiting, err := NewNoopCoordinator().HigherPriorityDemand(context.Background(), "compute-savings-plan", 50)
	if err != nil || waiting {
		t.Errorf("HigherPriorityDemand() = %v, %v; want false, nil", waiting, err)
	}
}
