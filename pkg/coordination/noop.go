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

import "context"

// NoopCoordinator is a no-op coordinator for single-cluster deployments.
//
// When coordination is disabled (coordination.backend: ""), this implementation
// is used to maintain backward compatibility. All claim operations succeed immediately,
// allowing the cluster to operate independently without distributed coordination.
//
// This ensures existing single-cluster deployments continue to work without changes.
type NoopCoordinator struct{}

// NewNoopCoordinator creates a new no-op coordinator.
func NewNoopCoordinator() *NoopCoordinator {
	return &NoopCoordinator{}
}

// TryClaim always succeeds with the full requested amount.
//
// In single-cluster mode, there's no coordination needed, so all claims succeed.
func (n *NoopCoordinator) TryClaim(ctx context.Context, req ClaimRequest) (*ClaimResult, error) {
	return &ClaimResult{
		Claimed:      true,
		Amount:       req.RequestedAmount,
		TotalClaimed: req.RequestedAmount,
		Reason:       "coordination disabled, single-cluster mode",
	}, nil
}

// RenewClaim is a no-op in single-cluster mode.
func (n *NoopCoordinator) RenewClaim(ctx context.Context, clusterID, capacityType string) error {
	return nil
}

// ReleaseClaim is a no-op in single-cluster mode.
func (n *NoopCoordinator) ReleaseClaim(ctx context.Context, clusterID, capacityType string) error {
	return nil
}

// GetTotalClaimed returns 0 in single-cluster mode.
//
// Since there's no coordination, we don't track total claimed capacity.
func (n *NoopCoordinator) GetTotalClaimed(ctx context.Context, capacityType string) (float64, error) {
	return 0, nil
}

// HigherPriorityDemand always returns false: without coordination nothing is borrowed.
func (n *NoopCoordinator) HigherPriorityDemand(ctx context.Context, capacityType string, ceilingPercent float64) (bool, error) {
	return false, nil
}

// GetMyClaim returns nil in single-cluster mode.
//
// Claims don't exist when coordination is disabled.
func (n *NoopCoordinator) GetMyClaim(ctx context.Context, clusterID, capacityType string) (*Claim, error) {
	return nil, nil
}

// Close is a no-op in single-cluster mode.
func (n *NoopCoordinator) Close() error {
	return nil
}
