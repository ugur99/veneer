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

package reconciler

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/nextdoor/veneer/internal/testutil"
	"github.com/nextdoor/veneer/pkg/config"
	"github.com/nextdoor/veneer/pkg/coordination"
	"github.com/nextdoor/veneer/pkg/overlay"
	"github.com/nextdoor/veneer/pkg/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// fakeCoordinator records claim attempts and returns scripted responses.
type fakeCoordinator struct {
	myClaim    *coordination.Claim
	myClaimErr error
	result     *coordination.ClaimResult
	claimErr   error
	requests   []coordination.ClaimRequest

	demand         bool
	demandErr      error
	demandCeilings []float64
}

func (f *fakeCoordinator) HigherPriorityDemand(_ context.Context, _ string, ceiling float64) (bool, error) {
	f.demandCeilings = append(f.demandCeilings, ceiling)
	return f.demand, f.demandErr
}

func (f *fakeCoordinator) TryClaim(_ context.Context, req coordination.ClaimRequest) (*coordination.ClaimResult, error) {
	f.requests = append(f.requests, req)
	return f.result, f.claimErr
}

func (f *fakeCoordinator) GetMyClaim(context.Context, string, string) (*coordination.Claim, error) {
	return f.myClaim, f.myClaimErr
}

func (f *fakeCoordinator) RenewClaim(context.Context, string, string) error         { return nil }
func (f *fakeCoordinator) ReleaseClaim(context.Context, string, string) error       { return nil }
func (f *fakeCoordinator) GetTotalClaimed(context.Context, string) (float64, error) { return 0, nil }
func (f *fakeCoordinator) Close() error                                             { return nil }

// TestMetricsReconciler_ComputeSavingsPlanCoordination covers how a Compute SP
// decision is gated on holding a capacity claim.
func TestMetricsReconciler_ComputeSavingsPlanCoordination(t *testing.T) {
	granted := &coordination.ClaimResult{Claimed: true, Amount: 10, TotalClaimed: 10, Reason: "claim succeeded"}
	denied := &coordination.ClaimResult{
		DeniedBy: coordination.DenialInsufficientCapacity,
		Reason:   "insufficient capacity (requested $10.00/hour)",
	}
	deniedByPriority := &coordination.ClaimResult{
		DeniedBy: coordination.DenialPriorityCeiling,
		Reason:   "capacity reserved for higher-priority clusters (priority low, ceiling 50%)",
	}

	tests := []struct {
		name        string
		coord       *fakeCoordinator
		wantExist   bool
		wantClaims  int
		wantReason  string
		wantDemands int
	}{
		{
			name:       "no claim held, claim granted",
			coord:      &fakeCoordinator{result: granted},
			wantExist:  true,
			wantClaims: 1,
		},
		{
			name:       "no claim held, claim denied",
			coord:      &fakeCoordinator{result: denied},
			wantExist:  false,
			wantClaims: 1,
			wantReason: "insufficient capacity",
		},
		{
			name:       "no claim held, capacity reserved for higher priority",
			coord:      &fakeCoordinator{result: deniedByPriority},
			wantExist:  false,
			wantClaims: 1,
			wantReason: "reserved for higher-priority",
		},
		{
			// Regression: re-claiming an already-held claim used to be denied
			// with "claim already exists", deleting the overlay every other cycle.
			name: "active claim held, kept without re-claiming",
			coord: &fakeCoordinator{
				myClaim: &coordination.Claim{ExpiresAt: time.Now().Add(5 * time.Minute)},
				result:  &coordination.ClaimResult{Reason: "claim already exists for this cluster"},
			},
			wantExist:  true,
			wantClaims: 0,
		},
		{
			name: "expired claim held, must re-claim",
			coord: &fakeCoordinator{
				myClaim: &coordination.Claim{ExpiresAt: time.Now().Add(-5 * time.Minute)},
				result:  granted,
			},
			wantExist:  true,
			wantClaims: 1,
		},
		{
			name: "borrowed claim, higher priority waiting, yields",
			coord: &fakeCoordinator{
				myClaim: &coordination.Claim{ExpiresAt: time.Now().Add(5 * time.Minute), Borrowed: true},
				demand:  true,
			},
			wantExist:   false,
			wantClaims:  0,
			wantReason:  "yielding borrowed capacity",
			wantDemands: 1,
		},
		{
			name: "borrowed claim, nobody waiting, kept",
			coord: &fakeCoordinator{
				myClaim: &coordination.Claim{ExpiresAt: time.Now().Add(5 * time.Minute), Borrowed: true},
			},
			wantExist:   true,
			wantDemands: 1,
		},
		{
			// Only borrowed capacity is given back; a claim within the
			// cluster's own share is never preempted.
			name: "own-share claim, higher priority waiting, kept without checking",
			coord: &fakeCoordinator{
				myClaim: &coordination.Claim{ExpiresAt: time.Now().Add(5 * time.Minute)},
				demand:  true,
			},
			wantExist:   true,
			wantDemands: 0,
		},
		{
			// Borrowing never risks over-commit, so a failed demand check keeps
			// the claim rather than deleting a working overlay.
			name: "borrowed claim, demand check fails, kept",
			coord: &fakeCoordinator{
				myClaim:   &coordination.Claim{ExpiresAt: time.Now().Add(5 * time.Minute), Borrowed: true},
				demandErr: errors.New("dynamodb unavailable"),
			},
			wantExist:   true,
			wantDemands: 1,
		},
		{
			name:       "claim lookup fails, fail closed",
			coord:      &fakeCoordinator{myClaimErr: errors.New("dynamodb unavailable")},
			wantExist:  false,
			wantClaims: 0,
			wantReason: "coordination error",
		},
		{
			name:       "claim attempt fails, fail closed",
			coord:      &fakeCoordinator{claimErr: errors.New("dynamodb unavailable")},
			wantExist:  false,
			wantClaims: 1,
			wantReason: "coordination error",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := testutil.NewMockPrometheusServer()
			defer server.Close()
			server.SetMetrics(
				testutil.LuminaMetricsWithSPCapacity(),
				testutil.LuminaMetricsWithSPUtilization(),
			)
			promClient, err := prometheus.NewClient(server.URL, "123456789012", "us-west-2", logr.Discard())
			if err != nil {
				t.Fatal(err)
			}

			cfg := metricsTestConfig()
			cfg.Overlays.ComputeSavingsPlan.MinBelowThresholdDuration = 0
			cfg.Coordination.Backend = "dynamodb"
			cfg.Coordination.ClusterID = "cluster-1"
			cfg.Coordination.Priority = config.PriorityLow
			cfg.Coordination.BorrowIdleCapacity = true
			cfg.Coordination.DynamoDB.ClaimTTL = 10 * time.Minute

			r := &MetricsReconciler{
				PrometheusClient: promClient,
				Config:           cfg,
				DecisionEngine:   overlay.NewDecisionEngine(cfg),
				Coordinator:      tt.coord,
				Client:           fake.NewClientBuilder().WithScheme(metricsTestScheme(t)).Build(),
				Logger:           logr.Discard(),
			}

			decisions, err := r.analyzeComputeSavingsPlans(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if len(decisions) != 1 {
				t.Fatalf("decisions = %d, want 1", len(decisions))
			}
			d := decisions[0]

			if d.ShouldExist != tt.wantExist {
				t.Errorf("ShouldExist = %v, want %v (reason %q)", d.ShouldExist, tt.wantExist, d.Reason)
			}
			if tt.wantReason != "" && !strings.Contains(d.Reason, tt.wantReason) {
				t.Errorf("Reason = %q, want it to contain %q", d.Reason, tt.wantReason)
			}
			if len(tt.coord.requests) != tt.wantClaims {
				t.Fatalf("TryClaim calls = %d, want %d", len(tt.coord.requests), tt.wantClaims)
			}

			if len(tt.coord.demandCeilings) != tt.wantDemands {
				t.Fatalf("HigherPriorityDemand calls = %d, want %d", len(tt.coord.demandCeilings), tt.wantDemands)
			}
			for _, ceiling := range tt.coord.demandCeilings {
				if ceiling != 50 {
					t.Errorf("demand checked against ceiling %v, want this cluster's 50", ceiling)
				}
			}

			for _, req := range tt.coord.requests {
				// The coordinator can only enforce the shared limit if it is told
				// what the limit is; a zero here would deny every claim.
				if req.AvailableCapacity != d.RemainingCapacity || req.AvailableCapacity <= 0 {
					t.Errorf("AvailableCapacity = %v, want Lumina remaining capacity %v", req.AvailableCapacity, d.RemainingCapacity)
				}
				if req.RequestedAmount != cfg.Overlays.ComputeSavingsPlan.MinRemainingCapacityDollars {
					t.Errorf("RequestedAmount = %v, want %v", req.RequestedAmount, cfg.Overlays.ComputeSavingsPlan.MinRemainingCapacityDollars)
				}
				if req.Priority != config.PriorityLow || req.CapacityCeilingPercent != 50 || !req.AllowBorrowing {
					t.Errorf("Priority/ceiling/borrow = %q/%v/%v, want low/50/true from config",
						req.Priority, req.CapacityCeilingPercent, req.AllowBorrowing)
				}
				if req.ClusterID != "cluster-1" || req.CapacityType != string(overlay.CapacityTypeComputeSavingsPlan) {
					t.Errorf("unexpected claim key %s/%s", req.ClusterID, req.CapacityType)
				}
			}
		})
	}
}
