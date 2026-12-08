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

// Package coordination provides distributed coordination for multi-cluster Veneer deployments.
//
// In environments where multiple Veneer instances share the same Savings Plans or Reserved Instances
// (via shared Prometheus/Lumina metrics), coordination prevents over-provisioning by ensuring
// clusters atomically claim capacity before creating NodeOverlays.
package coordination

import (
	"context"
	"errors"
	"time"
)

// Coordinator manages distributed capacity claims across clusters.
//
// Implementations must provide atomic claim operations and TTL-based expiration
// to handle cluster failures gracefully.
type Coordinator interface {
	// TryClaim attempts to atomically claim capacity for a specific capacity type.
	//
	// A claim succeeds only if it fits: the sum of all active (unexpired) claims
	// for the capacity type plus RequestedAmount must not exceed
	// req.AvailableCapacity. The check and the write are atomic across clusters,
	// so concurrent callers can never jointly over-commit.
	//
	// If this cluster already holds an active claim for the capacity type, the
	// request is denied; callers should check GetMyClaim first and keep an
	// existing claim alive with RenewClaim.
	//
	// Returns:
	//   - ClaimResult with Claimed=true if the claim succeeded
	//   - ClaimResult with Claimed=false and Reason if the claim was denied
	//   - Error only for infrastructure failures (e.g., DynamoDB unavailable)
	//
	// The caller should check both err and result.Claimed to determine success.
	TryClaim(ctx context.Context, req ClaimRequest) (*ClaimResult, error)

	// RenewClaim extends the expiration timestamp of an existing claim.
	//
	// This prevents claim expiration for active clusters. Should be called
	// periodically (e.g., every 5 minutes) while the overlay remains active.
	//
	// Returns an error wrapping ErrClaimNotHeld if:
	//   - No claim exists for this cluster/capacityType, or it has already expired.
	//     An expired claim may have been counted as free by another cluster, so it
	//     must be re-acquired through TryClaim rather than revived.
	//
	// Returns other errors if:
	//   - Infrastructure failure (e.g., DynamoDB unavailable)
	RenewClaim(ctx context.Context, clusterID, capacityType string) error

	// ReleaseClaim deletes an existing capacity claim.
	//
	// Called when:
	//   - Overlay is deleted (capacity exhausted or utilization above threshold)
	//   - Cluster is shutting down gracefully
	//
	// If no claim exists, this is a no-op (idempotent).
	ReleaseClaim(ctx context.Context, clusterID, capacityType string) error

	// GetTotalClaimed returns the total capacity claimed by all clusters for a capacity type.
	//
	// Expired claims (ExpiresAt < now) are automatically filtered out from the total.
	//
	// Used to calculate remaining available capacity:
	//   available = prometheusRemaining - getTotalClaimed()
	GetTotalClaimed(ctx context.Context, capacityType string) (float64, error)

	// HigherPriorityDemand reports whether any cluster with a ceiling above
	// ceilingPercent was recently denied capacity for this capacity type.
	//
	// A cluster holding a borrowed claim calls this each reconcile and gives the
	// claim back (deletes its overlay, then releases) when it returns true.
	HigherPriorityDemand(ctx context.Context, capacityType string, ceilingPercent float64) (bool, error)

	// GetMyClaim returns this cluster's active claim for a capacity type.
	//
	// Returns nil if no claim exists for this cluster/capacityType.
	GetMyClaim(ctx context.Context, clusterID, capacityType string) (*Claim, error)

	// Close releases resources (e.g., AWS SDK clients).
	//
	// Should be called during graceful shutdown.
	Close() error
}

// DenialKind classifies why TryClaim denied a claim.
type DenialKind string

const (
	// DenialAlreadyHeld: this cluster already holds an active claim.
	DenialAlreadyHeld DenialKind = "already_held"
	// DenialInsufficientCapacity: the claim would exceed the available capacity.
	DenialInsufficientCapacity DenialKind = "insufficient_capacity"
	// DenialPriorityCeiling: capacity remains, but it is reserved for clusters
	// with a higher priority ceiling than this one.
	DenialPriorityCeiling DenialKind = "priority_ceiling"
)

// ErrClaimNotHeld is returned by RenewClaim when the cluster has no active claim.
var ErrClaimNotHeld = errors.New("no active capacity claim held")

// ClaimRequest represents a capacity claim request.
type ClaimRequest struct {
	// ClusterID uniquely identifies the cluster making the claim.
	ClusterID string

	// CapacityType identifies the type of capacity being claimed.
	// Examples: "compute-savings-plan", "ec2-instance-savings-plan:m5:us-west-2"
	CapacityType string

	// RequestedAmount is the capacity amount to claim in $/hour.
	RequestedAmount float64

	// AvailableCapacity is the total capacity in $/hour that all clusters share,
	// as reported by Lumina. The claim is denied if active claims plus
	// RequestedAmount would exceed it. A zero value denies every claim rather
	// than meaning "unlimited", so a missing value can never cause over-commit.
	AvailableCapacity float64

	// Priority is the claiming cluster's tier ("high", "medium", "low"). It is
	// stored on the claim for visibility; admission uses CapacityCeilingPercent.
	Priority string

	// CapacityCeilingPercent limits how full this cluster may make the shared
	// pool: the claim is denied if active claims plus RequestedAmount would exceed
	// this percentage of AvailableCapacity. Lower priority tiers use lower
	// ceilings, leaving headroom only higher tiers can claim. Zero means 100%,
	// which is safe because the AvailableCapacity limit always applies.
	CapacityCeilingPercent float64

	// AllowBorrowing lets the claim exceed CapacityCeilingPercent (never
	// AvailableCapacity) while no cluster with a higher ceiling has recently
	// been denied capacity. Such claims are marked Borrowed and are expected to
	// be given back when HigherPriorityDemand reports demand.
	AllowBorrowing bool

	// OverlayName is the name of the NodeOverlay this claim supports.
	// Used for debugging and auditing.
	OverlayName string

	// ExpiresAt is when this claim should expire if not renewed.
	ExpiresAt time.Time
}

// ClaimResult represents the result of a claim attempt.
type ClaimResult struct {
	// Claimed indicates whether the claim succeeded.
	// false means the claim was denied (see Reason for details).
	Claimed bool

	// Amount is the actual capacity claimed in $/hour.
	// May be less than requested if only partial capacity is available.
	// Zero if Claimed=false.
	Amount float64

	// TotalClaimed is the total capacity claimed by all clusters (including this one).
	// Updated after the claim operation completes.
	TotalClaimed float64

	// Borrowed is true when the claim was admitted above the priority ceiling
	// using idle headroom reserved for higher tiers.
	Borrowed bool

	// DeniedBy says why a claim was denied, for callers and metrics that should
	// not parse Reason. Empty when Claimed is true.
	DeniedBy DenialKind

	// Reason is a human-readable explanation for the result.
	// Examples:
	//   - "claim succeeded"
	//   - "insufficient capacity (requested $50, only $30 available)"
	//   - "claim already exists for this cluster"
	Reason string
}

// Claim represents an active capacity claim.
type Claim struct {
	// ClusterID identifies the cluster that owns this claim.
	ClusterID string

	// CapacityType identifies the type of capacity claimed.
	CapacityType string

	// Amount is the claimed capacity in $/hour.
	Amount float64

	// Timestamp is when the claim was created.
	Timestamp time.Time

	// ExpiresAt is when the claim will expire if not renewed.
	ExpiresAt time.Time

	// OverlayName is the NodeOverlay this claim supports.
	OverlayName string

	// Priority is the tier the cluster had when it made the claim.
	// Empty for claims written before priorities existed.
	Priority string

	// Borrowed is true when the claim uses headroom reserved for higher tiers
	// and must be given back when they ask for capacity.
	Borrowed bool
}
