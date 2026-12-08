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

// Package reconciler provides Kubernetes controllers for managing cost-aware provisioning.
//
// The metrics reconciler periodically queries Prometheus for Lumina metrics,
// makes overlay lifecycle decisions, and creates/updates/deletes NodeOverlay resources.
package reconciler

import (
	"context"
	"fmt"
	"time"

	"github.com/go-logr/logr"
	"github.com/nextdoor/veneer/pkg/config"
	"github.com/nextdoor/veneer/pkg/coordination"
	veneermetrics "github.com/nextdoor/veneer/pkg/metrics"
	"github.com/nextdoor/veneer/pkg/overlay"
	"github.com/nextdoor/veneer/pkg/preference"
	"github.com/nextdoor/veneer/pkg/prometheus"
	"k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
	karpenterv1alpha1 "sigs.k8s.io/karpenter/pkg/apis/v1alpha1"
)

// Default configuration values for the reconciler.
const (
	// DefaultReconcileInterval is the default interval between reconciliation cycles.
	DefaultReconcileInterval = 5 * time.Minute

	// MaxSavingsPlanFreshnessSeconds is the maximum age of Savings Plan data before it's considered stale.
	// Lumina refreshes SP data hourly, so we allow 65 minutes (1 hour + buffer).
	MaxSavingsPlanFreshnessSeconds = 3900.0 // 65 minutes

	// MaxReservedInstanceFreshnessSeconds is the maximum age of Reserved Instance data before it's considered stale.
	// Lumina refreshes RI data hourly, so we allow 65 minutes (1 hour + buffer).
	MaxReservedInstanceFreshnessSeconds = 3900.0 // 65 minutes
)

// MetricsReconciler periodically queries Prometheus for Lumina metrics.
// It analyzes capacity utilization, makes overlay lifecycle decisions,
// and creates/updates/deletes NodeOverlay resources in the cluster.
type MetricsReconciler struct {
	// PrometheusClient is the client for querying Lumina metrics
	PrometheusClient *prometheus.Client

	// Config is the controller configuration
	Config *config.Config

	// DecisionEngine analyzes capacity and determines overlay lifecycle
	DecisionEngine *overlay.DecisionEngine

	// Generator creates NodeOverlay specs from decisions
	Generator *overlay.Generator

	// Coordinator manages distributed capacity claims for multi-cluster coordination.
	// When coordination is disabled, this will be a NoopCoordinator.
	Coordinator coordination.Coordinator

	// Client is the Kubernetes client for managing NodeOverlay resources
	Client client.Client

	// Logger is the structured logger for this reconciler
	Logger logr.Logger

	// Interval is how often to query metrics (default: 5 minutes)
	Interval time.Duration

	// Metrics holds the Prometheus metrics for recording reconciler behavior.
	// This follows Lumina's pattern of passing metrics struct to reconcilers.
	Metrics *veneermetrics.Metrics

	// observedFailures deduplicates validation error counters across periodic
	// reconciliations while an overlay remains in the same failed state.
	observedFailures map[string]observedOverlayFailure
}

// Start begins the metrics reconciliation loop.
// It runs until the context is cancelled.
func (r *MetricsReconciler) Start(ctx context.Context) error {
	r.Logger.Info("Starting metrics reconciler", "interval", r.Interval)

	// Use default interval if not set
	if r.Interval == 0 {
		r.Interval = DefaultReconcileInterval
	}

	ticker := time.NewTicker(r.Interval)
	defer ticker.Stop()

	// Start claim renewal goroutine if coordination is enabled
	if r.Coordinator != nil && r.Config.Coordination.Backend != "" {
		renewalInterval := r.Config.Coordination.DynamoDB.RenewalInterval
		if renewalInterval == 0 {
			renewalInterval = 5 * time.Minute
		}

		renewalTicker := time.NewTicker(renewalInterval)
		defer renewalTicker.Stop()

		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case <-renewalTicker.C:
					r.renewActiveClaims(ctx)
				}
			}
		}()

		r.Logger.Info("Claim renewal goroutine started", "renewal_interval", renewalInterval)
	}

	// Run once immediately on startup
	r.runReconcileWithMetrics(ctx)

	// Then run on the ticker interval
	for {
		select {
		case <-ctx.Done():
			r.Logger.Info("Metrics reconciler stopped")
			return nil
		case <-ticker.C:
			r.runReconcileWithMetrics(ctx)
		}
	}
}

// runReconcileWithMetrics wraps reconcile with metrics recording.
func (r *MetricsReconciler) runReconcileWithMetrics(ctx context.Context) {
	startTime := time.Now()
	err := r.reconcile(ctx)
	duration := time.Since(startTime).Seconds()

	if err != nil {
		r.Logger.Error(err, "Failed to reconcile metrics")
		if r.Metrics != nil {
			r.Metrics.RecordReconciliation(veneermetrics.ResultError, duration)
		}
	} else {
		if r.Metrics != nil {
			r.Metrics.RecordReconciliation(veneermetrics.ResultSuccess, duration)
		}
	}
}

// reconcile queries Prometheus, makes overlay decisions, and generates NodeOverlay specs.
// The error return is kept for interface consistency with runReconcileWithMetrics,
// but we always return nil because errors are logged and handled gracefully to allow
// partial reconciliation when some data sources are unavailable.
//
//nolint:unparam // error is always nil by design - we handle errors gracefully
func (r *MetricsReconciler) reconcile(ctx context.Context) error {
	r.Logger.V(1).Info("Reconciling metrics")

	// Type-level disables are desired-state controls, not query controls. Clean up
	// existing managed overlays before consulting Lumina so stale or unavailable
	// telemetry cannot leave a disabled overlay active.
	r.cleanupDisabledOverlayTypes(ctx)

	// Collect all decisions and remember which capacity types had a complete,
	// fresh observation. Only observed types are safe to garbage collect.
	var decisions []overlay.Decision
	observedTypes := make(map[overlay.CapacityType]bool)

	// Check Savings Plan data freshness and analyze if data is fresh enough
	spFreshness, spFreshnessErr := r.queryDataFreshness(ctx, prometheus.DataTypeSavingsPlans)
	if spFreshnessErr != nil {
		r.Logger.Error(spFreshnessErr, "Failed to query Savings Plan data freshness")
		if r.DecisionEngine != nil {
			r.DecisionEngine.ResetComputeEligibility()
		}
	} else {
		r.Logger.Info("Lumina Savings Plan data freshness", "age_seconds", spFreshness)

		if spFreshness <= MaxSavingsPlanFreshnessSeconds {
			if r.Config == nil || r.Config.Overlays.ComputeSavingsPlan.Enabled {
				computeDecisions, err := r.analyzeComputeSavingsPlans(ctx)
				if err != nil {
					r.Logger.Error(err, "Failed to analyze Compute Savings Plans")
					if r.DecisionEngine != nil {
						r.DecisionEngine.ResetComputeEligibility()
					}
				} else {
					observedTypes[overlay.CapacityTypeComputeSavingsPlan] = true
					decisions = append(decisions, computeDecisions...)
				}
			}

			if r.Config == nil || r.Config.Overlays.EC2InstanceSavingsPlan.Enabled {
				ec2Decisions, err := r.analyzeEC2InstanceSavingsPlans(ctx)
				if err != nil {
					r.Logger.Error(err, "Failed to analyze EC2 Instance Savings Plans")
				} else {
					observedTypes[overlay.CapacityTypeEC2InstanceSavingsPlan] = true
					decisions = append(decisions, ec2Decisions...)
				}
			}
		} else {
			r.Logger.Info("Skipping Savings Plan analysis due to stale data",
				"freshness_seconds", spFreshness,
				"max_freshness_seconds", MaxSavingsPlanFreshnessSeconds,
			)
			if r.DecisionEngine != nil {
				r.DecisionEngine.ResetComputeEligibility()
			}
		}
	}

	// Check Reserved Instance data freshness and analyze if data is fresh enough
	riFreshness, riFreshnessErr := r.queryDataFreshness(ctx, prometheus.DataTypeReservedInstances)
	if riFreshnessErr != nil {
		r.Logger.Error(riFreshnessErr, "Failed to query Reserved Instance data freshness")
	} else {
		r.Logger.Info("Lumina Reserved Instance data freshness", "age_seconds", riFreshness)

		if riFreshness <= MaxReservedInstanceFreshnessSeconds {
			if r.Config == nil || r.Config.Overlays.ReservedInstance.Enabled {
				riDecisions, err := r.analyzeReservedInstances(ctx)
				if err != nil {
					r.Logger.Error(err, "Failed to analyze Reserved Instances")
				} else {
					observedTypes[overlay.CapacityTypeReservedInstance] = true
					decisions = append(decisions, riDecisions...)
				}
			}
		} else {
			r.Logger.Info("Skipping Reserved Instance analysis due to stale data",
				"freshness_seconds", riFreshness,
				"max_freshness_seconds", MaxReservedInstanceFreshnessSeconds,
			)
		}
	}

	if r.Client != nil {
		r.cleanupMissingOverlays(ctx, decisions, observedTypes)
	}

	// Generate and apply NodeOverlay specs from decisions
	if r.Generator != nil && r.Client != nil && len(decisions) > 0 {
		generatedOverlays := r.Generator.GenerateAll(decisions)
		r.applyOverlays(ctx, generatedOverlays)
	}

	// Karpenter validates NodeOverlays asynchronously after the Kubernetes API
	// accepts them. Recount the actual cluster inventory after all mutations so
	// object and readiness gauges include status failures and stale objects rather
	// than only the successful actions attempted in this reconciliation.
	//
	// This client reads through controller-runtime's informer cache, which may not
	// have observed the writes above yet. RI and Savings Plan gauges are therefore
	// eventually consistent and can retain the previous value until the next
	// metrics reconciliation, at most one configured interval later.
	r.updateCostAwareOverlayStatus(ctx)

	r.Logger.V(1).Info("Metrics reconciliation complete",
		"decisions_count", len(decisions),
	)

	return nil
}

// queryDataFreshness queries Lumina data freshness for a specific data type with metrics instrumentation.
func (r *MetricsReconciler) queryDataFreshness(ctx context.Context, dataType prometheus.DataType) (float64, error) {
	startTime := time.Now()
	freshnessSeconds, err := r.PrometheusClient.DataFreshness(ctx, dataType)
	duration := time.Since(startTime).Seconds()

	// Determine max freshness based on data type
	var maxFreshness float64
	switch dataType {
	case prometheus.DataTypeSavingsPlans:
		maxFreshness = MaxSavingsPlanFreshnessSeconds
	case prometheus.DataTypeReservedInstances:
		maxFreshness = MaxReservedInstanceFreshnessSeconds
	default:
		maxFreshness = MaxSavingsPlanFreshnessSeconds // Default to SP threshold
	}

	if err != nil {
		if r.Metrics != nil {
			r.Metrics.RecordPrometheusQuery(veneermetrics.QueryTypeDataFreshness, duration, 0, err)
			r.Metrics.SetLuminaDataUnavailable()
		}
		return 0, err
	}

	if r.Metrics != nil {
		r.Metrics.RecordPrometheusQuery(veneermetrics.QueryTypeDataFreshness, duration, 1, nil)
		r.Metrics.SetLuminaDataFreshness(freshnessSeconds, maxFreshness)
	}

	return freshnessSeconds, nil
}

// analyzeComputeSavingsPlans queries and analyzes Compute Savings Plans.
func (r *MetricsReconciler) analyzeComputeSavingsPlans(ctx context.Context) ([]overlay.Decision, error) {
	// Query utilization with metrics
	startTime := time.Now()
	utilizations, err := r.PrometheusClient.QuerySavingsPlanUtilization(ctx, prometheus.SavingsPlanTypeCompute)
	duration := time.Since(startTime).Seconds()
	if r.Metrics != nil {
		r.Metrics.RecordPrometheusQuery(veneermetrics.QueryTypeSPUtilization, duration, len(utilizations), err)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to query Compute SP utilization: %w", err)
	}

	// Query capacity with metrics
	startTime = time.Now()
	capacities, err := r.PrometheusClient.QuerySavingsPlanCapacity(ctx, "")
	duration = time.Since(startTime).Seconds()
	if r.Metrics != nil {
		r.Metrics.RecordPrometheusQuery(veneermetrics.QueryTypeSPCapacity, duration, len(capacities), err)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to query SP capacity: %w", err)
	}

	// Filter to just Compute SPs
	var computeCapacities []prometheus.SavingsPlanCapacity
	for _, cap := range capacities {
		if cap.Type == prometheus.SavingsPlanTypeCompute {
			computeCapacities = append(computeCapacities, cap)
		}
	}

	if len(computeCapacities) == 0 {
		r.Logger.V(1).Info("No Compute Savings Plans found")
	}

	// Aggregate and analyze
	agg := overlay.AggregateComputeSavingsPlans(utilizations, computeCapacities)
	if r.DecisionEngine == nil {
		return nil, nil
	}

	// Seed hysteresis from cluster state. The dwell time delays creation, but an
	// existing eligible overlay must survive controller restart or leader failover.
	if r.Client != nil {
		name := r.Config.Overlays.Naming.ComputeSavingsPlanPrefix
		if name == "" {
			name = config.DefaultOverlayNamingComputeSPPrefix
		}
		existing := &karpenterv1alpha1.NodeOverlay{}
		if err := r.Client.Get(ctx, client.ObjectKey{Name: fmt.Sprintf("%s-global", name)}, existing); err == nil &&
			existing.Labels[overlay.LabelManagedBy] == overlay.LabelManagedByValue {
			r.DecisionEngine.MarkExisting(existing.Name)
		}
	}

	decision := r.DecisionEngine.AnalyzeComputeSavingsPlan(agg)

	// Distributed coordination: an overlay may only exist while this cluster holds
	// an active claim. A claim from an earlier reconcile is kept (the renewal loop
	// extends it); only clusters without one compete for new capacity. Treating
	// our own existing claim as a denial would delete the overlay every other
	// reconcile.
	if r.Coordinator != nil && decision.ShouldExist {
		claim, err := r.activeClaim(ctx, decision)
		if err != nil {
			r.Logger.Error(err, "Failed to check existing capacity claim", "overlay", decision.Name)
			// Fail closed: without knowing whether we hold capacity, creating or
			// keeping the overlay could over-commit the shared Savings Plan.
			decision.ShouldExist = false
			decision.Reason = fmt.Sprintf("coordination error: %v", err)
		} else if claim != nil {
			if claim.Borrowed && r.higherPriorityWaiting(ctx, decision) {
				// Give borrowed headroom back: the delete path removes the overlay
				// first and only then releases the claim, so capacity is never
				// double-counted while the overlay still exists.
				r.Logger.Info("Yielding borrowed capacity to higher-priority demand", "overlay", decision.Name)
				decision.ShouldExist = false
				decision.Reason = "yielding borrowed capacity to higher-priority demand"
			} else {
				r.Logger.V(1).Info("Capacity claim already held", "overlay", decision.Name, "borrowed", claim.Borrowed)
			}
		} else if claimResult, err := r.attemptCapacityClaim(ctx, decision, agg.TotalRemainingCapacity); err != nil {
			r.Logger.Error(err, "Failed to claim capacity", "overlay", decision.Name)
			// Fall back to not creating overlay on coordination failure
			decision.ShouldExist = false
			decision.Reason = fmt.Sprintf("coordination error: %v", err)
		} else if !claimResult.Claimed {
			r.Logger.Info("Capacity claim denied",
				"overlay", decision.Name,
				"priority", r.Config.Coordination.Priority,
				"denied_by", claimResult.DeniedBy,
				"reason", claimResult.Reason,
				"total_claimed", claimResult.TotalClaimed)
			decision.ShouldExist = false
			decision.Reason = claimResult.Reason
		} else {
			r.Logger.Info("Capacity claimed successfully",
				"overlay", decision.Name,
				"priority", r.Config.Coordination.Priority,
				"borrowed", claimResult.Borrowed,
				"claimed_amount", claimResult.Amount,
				"total_claimed", claimResult.TotalClaimed)
		}
	}

	// Record decision metric
	if r.Metrics != nil {
		r.Metrics.RecordDecision(
			veneermetrics.CapacityTypeComputeSP,
			veneermetrics.BoolToShouldExist(decision.ShouldExist),
			veneermetrics.SanitizeReason(decision.Reason),
		)
	}

	r.Logger.Info("Compute Savings Plan analysis",
		"total_remaining_capacity", agg.TotalRemainingCapacity,
		"utilization_percent", agg.UtilizationPercent,
		"should_exist", decision.ShouldExist,
		"reason", decision.Reason,
	)

	return []overlay.Decision{decision}, nil
}

// analyzeEC2InstanceSavingsPlans queries and analyzes EC2 Instance Savings Plans.
func (r *MetricsReconciler) analyzeEC2InstanceSavingsPlans(ctx context.Context) ([]overlay.Decision, error) {
	// Query utilization with metrics
	startTime := time.Now()
	utilizations, err := r.PrometheusClient.QuerySavingsPlanUtilization(ctx, prometheus.SavingsPlanTypeEC2Instance)
	duration := time.Since(startTime).Seconds()
	if r.Metrics != nil {
		r.Metrics.RecordPrometheusQuery(veneermetrics.QueryTypeSPUtilization, duration, len(utilizations), err)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to query EC2 Instance SP utilization: %w", err)
	}

	// Query capacity for all families with metrics
	startTime = time.Now()
	capacities, err := r.PrometheusClient.QuerySavingsPlanCapacity(ctx, "")
	duration = time.Since(startTime).Seconds()
	if r.Metrics != nil {
		r.Metrics.RecordPrometheusQuery(veneermetrics.QueryTypeSPCapacity, duration, len(capacities), err)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to query SP capacity: %w", err)
	}

	// Filter to just EC2 Instance SPs
	var ec2Capacities []prometheus.SavingsPlanCapacity
	for _, cap := range capacities {
		if cap.Type == prometheus.SavingsPlanTypeEC2Instance {
			ec2Capacities = append(ec2Capacities, cap)
		}
	}

	if len(ec2Capacities) == 0 {
		r.Logger.V(1).Info("No EC2 Instance Savings Plans found")
		return nil, nil
	}

	// Aggregate by family+region and analyze each
	aggByFamily := overlay.AggregateEC2InstanceSavingsPlans(utilizations, ec2Capacities)
	if r.DecisionEngine == nil {
		return nil, nil
	}

	decisions := make([]overlay.Decision, 0, len(aggByFamily))
	for key, agg := range aggByFamily {
		decision := r.DecisionEngine.AnalyzeEC2InstanceSavingsPlan(agg)

		// Record decision metric
		if r.Metrics != nil {
			r.Metrics.RecordDecision(
				veneermetrics.CapacityTypeEC2InstanceSP,
				veneermetrics.BoolToShouldExist(decision.ShouldExist),
				veneermetrics.SanitizeReason(decision.Reason),
			)
		}

		r.Logger.Info("EC2 Instance Savings Plan analysis",
			"family_region", key,
			"total_remaining_capacity", agg.TotalRemainingCapacity,
			"utilization_percent", agg.UtilizationPercent,
			"should_exist", decision.ShouldExist,
			"reason", decision.Reason,
		)

		decisions = append(decisions, decision)
	}

	return decisions, nil
}

// analyzeReservedInstances queries and analyzes Reserved Instances.
func (r *MetricsReconciler) analyzeReservedInstances(ctx context.Context) ([]overlay.Decision, error) {
	// Query all RIs with metrics
	startTime := time.Now()
	ris, err := r.PrometheusClient.QueryReservedInstances(ctx, "")
	duration := time.Since(startTime).Seconds()
	if r.Metrics != nil {
		r.Metrics.RecordPrometheusQuery(veneermetrics.QueryTypeRI, duration, len(ris), err)
	}
	if err != nil {
		if r.Metrics != nil {
			r.Metrics.SetReservedInstanceMetrics(false, nil)
		}
		return nil, fmt.Errorf("failed to query Reserved Instances: %w", err)
	}

	// Track RI counts for metrics
	riCounts := make(map[string]map[string]int)
	for _, ri := range ris {
		if riCounts[ri.InstanceType] == nil {
			riCounts[ri.InstanceType] = make(map[string]int)
		}
		riCounts[ri.InstanceType][ri.Region] += ri.Count
	}

	// Set RI metrics - data is available if query succeeded (even if empty)
	dataAvailable := len(ris) > 0
	if r.Metrics != nil {
		r.Metrics.SetReservedInstanceMetrics(dataAvailable, riCounts)
	}

	if len(ris) == 0 {
		r.Logger.V(1).Info("No Reserved Instances found")
		return nil, nil
	}

	// Aggregate by instance type+region and analyze each
	aggByType := overlay.AggregateReservedInstances(ris)
	if r.DecisionEngine == nil {
		return nil, nil
	}

	decisions := make([]overlay.Decision, 0, len(aggByType))
	for key, agg := range aggByType {
		decision := r.DecisionEngine.AnalyzeReservedInstance(agg)

		// Record decision metric
		if r.Metrics != nil {
			r.Metrics.RecordDecision(
				veneermetrics.CapacityTypeRI,
				veneermetrics.BoolToShouldExist(decision.ShouldExist),
				veneermetrics.SanitizeReason(decision.Reason),
			)
		}

		r.Logger.Info("Reserved Instance analysis",
			"type_region", key,
			"total_count", agg.TotalCount,
			"should_exist", decision.ShouldExist,
			"reason", decision.Reason,
		)

		decisions = append(decisions, decision)
	}

	return decisions, nil
}

func (r *MetricsReconciler) cleanupMissingOverlays(
	ctx context.Context,
	decisions []overlay.Decision,
	observedTypes map[overlay.CapacityType]bool,
) {
	if r.Client == nil {
		return
	}

	desired := make(map[string]struct{}, len(decisions))
	for _, decision := range decisions {
		desired[decision.Name] = struct{}{}
	}

	var existing karpenterv1alpha1.NodeOverlayList
	if err := r.Client.List(ctx, &existing, client.MatchingLabels{
		overlay.LabelManagedBy: overlay.LabelManagedByValue,
	}); err != nil {
		r.Logger.Error(err, "Failed to list managed NodeOverlays for garbage collection")
		return
	}
	for i := range existing.Items {
		item := &existing.Items[i]
		// Preference overlays have a separate lifecycle and must never be garbage
		// collected from capacity observations, even if labels evolve later.
		if preference.IsPreferenceOverlay(item) {
			continue
		}
		capacityType := capacityTypeFromLabel(item.Labels[overlay.LabelCapacityType])
		if !observedTypes[capacityType] {
			continue
		}
		if _, ok := desired[item.Name]; ok {
			continue
		}
		if err := r.Client.Delete(ctx, item); err != nil {
			if !errors.IsNotFound(err) {
				r.Logger.Error(err, "Failed to delete obsolete NodeOverlay", "name", item.Name)
			}
			continue
		}
		metricsCapacityType := veneermetrics.CapacityTypeFromOverlay(string(capacityType))
		if r.Metrics != nil {
			r.Metrics.RecordOverlayOperation(veneermetrics.OperationDelete, metricsCapacityType)
		}
		r.Logger.Info("Deleted NodeOverlay",
			"name", item.Name,
			"capacity_type", capacityType,
			"reason", "no longer present in capacity data",
		)
	}
}

// updateCostAwareOverlayStatus refreshes the object and readiness gauges for
// RI and Savings Plan overlays and reports explicit Karpenter rejections.
// Preference overlays are handled by NodePoolReconciler because their owner
// watch provides immediate status updates; cost-aware overlays are refreshed on
// the metrics reconciler interval.
func (r *MetricsReconciler) updateCostAwareOverlayStatus(ctx context.Context) {
	if r.Client == nil || r.Metrics == nil {
		return
	}

	var overlayList karpenterv1alpha1.NodeOverlayList
	if err := r.Client.List(ctx, &overlayList, client.MatchingLabels{
		overlay.LabelManagedBy: overlay.LabelManagedByValue,
	}); err != nil {
		r.Logger.Error(err, "Failed to inspect cost-aware NodeOverlays for status")
		return
	}

	counts := map[veneermetrics.CapacityType]int{
		veneermetrics.CapacityTypeComputeSP:     0,
		veneermetrics.CapacityTypeEC2InstanceSP: 0,
		veneermetrics.CapacityTypeRI:            0,
	}
	readyCounts := map[veneermetrics.CapacityType]int{
		veneermetrics.CapacityTypeComputeSP:     0,
		veneermetrics.CapacityTypeEC2InstanceSP: 0,
		veneermetrics.CapacityTypeRI:            0,
	}

	seenFailures := make(map[string]struct{})
	for i := range overlayList.Items {
		item := &overlayList.Items[i]
		if preference.IsPreferenceOverlay(item) {
			continue
		}

		capacityType := veneermetrics.CapacityTypeFromOverlay(string(
			capacityTypeFromLabel(item.Labels[overlay.LabelCapacityType]),
		))
		if _, tracked := counts[capacityType]; !tracked {
			continue
		}
		counts[capacityType]++

		failedCondition := failedNodeOverlayCondition(item)
		if failedCondition == nil {
			readyCounts[capacityType]++
			continue
		}

		failure := observedOverlayFailureFromCondition(failedCondition)
		seenFailures[item.Name] = struct{}{}
		r.Logger.Error(
			fmt.Errorf("%s condition failed: %s", failedCondition.Type, failedCondition.Message),
			"Karpenter rejected NodeOverlay",
			"overlay", item.Name,
			"capacity_type", capacityType,
			"condition", failedCondition.Type,
			"reason", failedCondition.Reason,
			"message", failedCondition.Message,
		)
		if r.recordFailureTransition(item.Name, failure) {
			r.Metrics.RecordOverlayOperationError(veneermetrics.OperationUpdate, veneermetrics.ErrorTypeValidation)
		}
	}

	r.clearRecoveredFailures(seenFailures)
	for capacityType, count := range counts {
		r.Metrics.SetOverlayCount(capacityType, count)
		r.Metrics.SetOverlayReady(capacityType, readyCounts[capacityType])
	}
}

func (r *MetricsReconciler) recordFailureTransition(name string, failure observedOverlayFailure) bool {
	if r.observedFailures == nil {
		r.observedFailures = make(map[string]observedOverlayFailure)
	}
	if previous, found := r.observedFailures[name]; found && previous == failure {
		return false
	}
	r.observedFailures[name] = failure
	return true
}

func (r *MetricsReconciler) clearRecoveredFailures(seen map[string]struct{}) {
	for name := range r.observedFailures {
		if _, failed := seen[name]; !failed {
			delete(r.observedFailures, name)
		}
	}
}

func capacityTypeFromLabel(value string) overlay.CapacityType {
	switch value {
	case "compute-savings-plan":
		return overlay.CapacityTypeComputeSavingsPlan
	case "ec2-instance-savings-plan":
		return overlay.CapacityTypeEC2InstanceSavingsPlan
	case "reserved-instance":
		return overlay.CapacityTypeReservedInstance
	default:
		return ""
	}
}

func (r *MetricsReconciler) cleanupDisabledOverlayTypes(ctx context.Context) {
	if r.Config == nil || r.Client == nil {
		return
	}

	disabled := map[string]bool{
		"compute-savings-plan":      !r.Config.Overlays.ComputeSavingsPlan.Enabled,
		"ec2-instance-savings-plan": !r.Config.Overlays.EC2InstanceSavingsPlan.Enabled,
		"reserved-instance":         !r.Config.Overlays.ReservedInstance.Enabled,
	}

	for capacityType, isDisabled := range disabled {
		if !isDisabled {
			continue
		}

		var overlays karpenterv1alpha1.NodeOverlayList
		if err := r.Client.List(ctx, &overlays, client.MatchingLabels{
			overlay.LabelManagedBy:    overlay.LabelManagedByValue,
			overlay.LabelCapacityType: capacityType,
		}); err != nil {
			r.Logger.Error(err, "Failed to list disabled NodeOverlay type", "capacity_type", capacityType)
			continue
		}
		for i := range overlays.Items {
			item := &overlays.Items[i]
			if err := r.Client.Delete(ctx, item); err != nil {
				if !errors.IsNotFound(err) {
					r.Logger.Error(err, "Failed to delete disabled NodeOverlay", "name", item.Name)
				}
				continue
			}
			metricsCapacityType := veneermetrics.CapacityTypeFromOverlay(
				string(capacityTypeFromLabel(capacityType)),
			)
			if r.Metrics != nil {
				r.Metrics.RecordOverlayOperation(veneermetrics.OperationDelete, metricsCapacityType)
			}
			r.Logger.Info("Deleted NodeOverlay",
				"name", item.Name,
				"capacity_type", capacityType,
				"reason", "overlay type disabled",
			)
		}
	}
}

// applyOverlays creates, updates, or deletes NodeOverlay resources based on decisions.
func (r *MetricsReconciler) applyOverlays(ctx context.Context, overlays []overlay.GeneratedOverlay) {
	createCount := 0
	updateCount := 0
	deleteCount := 0
	errorCount := 0

	for _, gen := range overlays {
		capacityType := veneermetrics.CapacityTypeFromOverlay(string(gen.Decision.CapacityType))

		switch gen.Action {
		case overlay.ActionCreate:
			if gen.Overlay != nil {
				// Validate the generated overlay
				if validationErrors := overlay.ValidateOverlay(gen.Overlay); len(validationErrors) > 0 {
					r.Logger.Error(nil, "Generated overlay failed validation",
						"name", gen.Overlay.Name,
						"errors", validationErrors,
					)
					if r.Metrics != nil {
						r.Metrics.RecordOverlayOperationError(veneermetrics.OperationCreate, veneermetrics.ErrorTypeValidation)
					}
					errorCount++
					continue
				}

				// Check if overlay already exists
				existing := &karpenterv1alpha1.NodeOverlay{}
				err := r.Client.Get(ctx, client.ObjectKey{Name: gen.Overlay.Name}, existing)

				if errors.IsNotFound(err) {
					// Create new overlay
					if err := r.Client.Create(ctx, gen.Overlay); err != nil {
						r.Logger.Error(err, "Failed to create NodeOverlay",
							"name", gen.Overlay.Name,
						)
						if r.Metrics != nil {
							r.Metrics.RecordOverlayOperationError(veneermetrics.OperationCreate, veneermetrics.ErrorTypeAPI)
						}
						errorCount++
						continue
					}
					if r.Metrics != nil {
						r.Metrics.RecordOverlayOperation(veneermetrics.OperationCreate, capacityType)
					}
					createCount++
					r.Logger.Info("Created NodeOverlay",
						"name", gen.Overlay.Name,
						"capacity_type", gen.Decision.CapacityType,
						"weight", gen.Decision.Weight,
						"price_adjustment", gen.Decision.PriceAdjustment,
						"reason", gen.Decision.Reason,
					)
				} else if err != nil {
					r.Logger.Error(err, "Failed to check existing NodeOverlay",
						"name", gen.Overlay.Name,
					)
					if r.Metrics != nil {
						r.Metrics.RecordOverlayOperationError(veneermetrics.OperationCreate, veneermetrics.ErrorTypeAPI)
					}
					errorCount++
					continue
				} else {
					// Update existing overlay if spec differs
					// Copy the resource version from existing to allow update
					gen.Overlay.ResourceVersion = existing.ResourceVersion
					if err := r.Client.Update(ctx, gen.Overlay); err != nil {
						r.Logger.Error(err, "Failed to update NodeOverlay",
							"name", gen.Overlay.Name,
						)
						if r.Metrics != nil {
							r.Metrics.RecordOverlayOperationError(veneermetrics.OperationUpdate, veneermetrics.ErrorTypeAPI)
						}
						errorCount++
						continue
					}
					if r.Metrics != nil {
						r.Metrics.RecordOverlayOperation(veneermetrics.OperationUpdate, capacityType)
					}
					updateCount++
					r.Logger.V(1).Info("Updated NodeOverlay",
						"name", gen.Overlay.Name,
						"capacity_type", gen.Decision.CapacityType,
					)
				}
			}

		case overlay.ActionDelete:
			// Check if overlay exists before deleting
			existing := &karpenterv1alpha1.NodeOverlay{}
			err := r.Client.Get(ctx, client.ObjectKey{Name: gen.Decision.Name}, existing)

			if errors.IsNotFound(err) {
				// Already gone, nothing to do
				r.Logger.V(1).Info("NodeOverlay already deleted",
					"name", gen.Decision.Name,
				)
				continue
			} else if err != nil {
				r.Logger.Error(err, "Failed to check existing NodeOverlay for deletion",
					"name", gen.Decision.Name,
				)
				if r.Metrics != nil {
					r.Metrics.RecordOverlayOperationError(veneermetrics.OperationDelete, veneermetrics.ErrorTypeAPI)
				}
				errorCount++
				continue
			}

			// Only delete if it's managed by Veneer
			if existing.Labels[overlay.LabelManagedBy] != overlay.LabelManagedByValue {
				r.Logger.Info("Skipping deletion of NodeOverlay not managed by Veneer",
					"name", gen.Decision.Name,
					"managed_by", existing.Labels[overlay.LabelManagedBy],
				)
				continue
			}

			if err := r.Client.Delete(ctx, existing); err != nil {
				r.Logger.Error(err, "Failed to delete NodeOverlay",
					"name", gen.Decision.Name,
				)
				if r.Metrics != nil {
					r.Metrics.RecordOverlayOperationError(veneermetrics.OperationDelete, veneermetrics.ErrorTypeAPI)
				}
				errorCount++
				continue
			}

			// Release capacity claim after successful deletion
			if r.Coordinator != nil {
				startTime := time.Now()
				if err := r.Coordinator.ReleaseClaim(ctx, r.Config.Coordination.ClusterID, string(gen.Decision.CapacityType)); err != nil {
					r.Logger.Error(err, "Failed to release capacity claim",
						"overlay", gen.Decision.Name,
						"capacity_type", gen.Decision.CapacityType)
					// Don't fail the deletion - overlay is already deleted
					if r.Metrics != nil {
						r.Metrics.RecordCoordinationError("release_failed")
					}
				} else {
					// Claim released successfully
					if r.Metrics != nil {
						duration := time.Since(startTime).Seconds()
						r.Metrics.RecordCoordinationOperation("release", duration)
						// Clear the claimed capacity metric
						r.Metrics.SetCoordinationClaimedCapacity(
							r.Config.Coordination.ClusterID,
							string(gen.Decision.CapacityType),
							0,
						)
					}
				}
			}

			if r.Metrics != nil {
				r.Metrics.RecordOverlayOperation(veneermetrics.OperationDelete, capacityType)
			}
			deleteCount++
			r.Logger.Info("Deleted NodeOverlay",
				"name", gen.Decision.Name,
				"capacity_type", gen.Decision.CapacityType,
				"reason", gen.Decision.Reason,
			)
		}
	}

	r.Logger.Info("NodeOverlay reconciliation summary",
		"created", createCount,
		"updated", updateCount,
		"deleted", deleteCount,
		"errors", errorCount,
	)
}

// activeClaim returns this cluster's unexpired claim for the decision's
// capacity type, or nil if it holds none.
func (r *MetricsReconciler) activeClaim(ctx context.Context, decision overlay.Decision) (*coordination.Claim, error) {
	claim, err := r.Coordinator.GetMyClaim(ctx, r.Config.Coordination.ClusterID, string(decision.CapacityType))
	if err != nil {
		return nil, err
	}
	// Whole-second comparison matches how the coordinator stores and expires claims.
	if claim == nil || claim.ExpiresAt.Unix() < time.Now().Unix() {
		return nil, nil
	}
	return claim, nil
}

// higherPriorityWaiting reports whether a cluster with a higher priority
// ceiling is waiting for capacity this cluster borrowed.
//
// Errors keep the borrowed claim: borrowing never risks over-committing the
// Savings Plan, so failing open here only delays giving capacity back.
func (r *MetricsReconciler) higherPriorityWaiting(ctx context.Context, decision overlay.Decision) bool {
	waiting, err := r.Coordinator.HigherPriorityDemand(ctx, string(decision.CapacityType),
		r.Config.Coordination.CapacityCeilingPercent())
	if err != nil {
		r.Logger.Error(err, "Failed to check higher-priority demand; keeping borrowed claim", "overlay", decision.Name)
		return false
	}
	return waiting
}

// attemptCapacityClaim tries to claim capacity before creating an overlay.
//
// This ensures that in multi-cluster environments, only one cluster at a time
// can create an overlay for a given capacity type, preventing over-provisioning.
func (r *MetricsReconciler) attemptCapacityClaim(
	ctx context.Context,
	decision overlay.Decision,
	totalRemaining float64,
) (*coordination.ClaimResult, error) {
	// Calculate claim amount based on strategy
	claimAmount := r.calculateClaimAmount(totalRemaining)

	// Track claim operation duration
	startTime := time.Now()

	// Try to claim capacity
	result, err := r.Coordinator.TryClaim(ctx, coordination.ClaimRequest{
		ClusterID:       r.Config.Coordination.ClusterID,
		CapacityType:    string(decision.CapacityType),
		RequestedAmount: claimAmount,
		// Lumina's remaining capacity is the pool every cluster shares; the
		// coordinator admits this claim only if all active claims still fit in it.
		AvailableCapacity: totalRemaining,
		// Lower priority tiers stop claiming before the pool is full, leaving
		// headroom that only higher tiers can use.
		Priority:               r.Config.Coordination.Priority,
		CapacityCeilingPercent: r.Config.Coordination.CapacityCeilingPercent(),
		AllowBorrowing:         r.Config.Coordination.BorrowIdleCapacity,
		OverlayName:            decision.Name,
		ExpiresAt:              time.Now().Add(r.Config.Coordination.DynamoDB.ClaimTTL),
	})

	// Record metrics
	if r.Metrics != nil {
		duration := time.Since(startTime).Seconds()
		r.Metrics.RecordCoordinationOperation("claim", duration)

		if err != nil {
			// Infrastructure error
			r.Metrics.RecordCoordinationClaimAttempt(
				r.Config.Coordination.ClusterID,
				string(decision.CapacityType),
				"error",
			)
			r.Metrics.RecordCoordinationError("claim_failed")
		} else if result.Claimed {
			// Claim succeeded. Borrowed claims are reported separately because
			// they will be given back when higher tiers need the capacity.
			outcome := "success"
			if result.Borrowed {
				outcome = "success_borrowed"
			}
			r.Metrics.RecordCoordinationClaimAttempt(
				r.Config.Coordination.ClusterID,
				string(decision.CapacityType),
				outcome,
			)
			r.Metrics.SetCoordinationClaimedCapacity(
				r.Config.Coordination.ClusterID,
				string(decision.CapacityType),
				result.Amount,
			)
			r.Metrics.SetCoordinationTotalClaimed(
				string(decision.CapacityType),
				result.TotalClaimed,
			)
		} else {
			// Claim denied. Priority denials are reported separately so operators
			// can tell "pool is full" from "pool is reserved for higher tiers".
			outcome := "denied"
			if result.DeniedBy == coordination.DenialPriorityCeiling {
				outcome = "denied_priority"
			}
			r.Metrics.RecordCoordinationClaimAttempt(
				r.Config.Coordination.ClusterID,
				string(decision.CapacityType),
				outcome,
			)
			r.Metrics.SetCoordinationTotalClaimed(
				string(decision.CapacityType),
				result.TotalClaimed,
			)
		}
	}

	return result, err
}

// calculateClaimAmount determines how much capacity to claim.
//
// Strategy: Fixed amount (simple and predictable)
// Each cluster claims exactly MinRemainingCapacityDollars (default $50/hour).
//
// This prevents starvation and ensures fair distribution across clusters.
// Future enhancement: could support proportional claims based on config.
func (r *MetricsReconciler) calculateClaimAmount(totalRemaining float64) float64 {
	// Use MinRemainingCapacityDollars as the claim size
	minClaim := r.Config.Overlays.ComputeSavingsPlan.MinRemainingCapacityDollars

	// Claim the minimum of (totalRemaining, minClaim)
	if totalRemaining >= minClaim {
		return minClaim
	}
	return totalRemaining
}

// renewActiveClaims renews all active claims for this cluster.
//
// This is called periodically (e.g., every 5 minutes) to extend the TTL
// of active claims and prevent them from expiring while overlays exist.
func (r *MetricsReconciler) renewActiveClaims(ctx context.Context) {
	// Check if Compute SP overlay exists
	computeOverlayName := r.Config.Overlays.Naming.ComputeSavingsPlanPrefix
	if computeOverlayName == "" {
		computeOverlayName = config.DefaultOverlayNamingComputeSPPrefix
	}
	computeOverlayName = fmt.Sprintf("%s-global", computeOverlayName)

	existing := &karpenterv1alpha1.NodeOverlay{}
	err := r.Client.Get(ctx, client.ObjectKey{Name: computeOverlayName}, existing)
	if err == nil && existing.Labels[overlay.LabelManagedBy] == overlay.LabelManagedByValue {
		// Overlay exists, renew claim
		startTime := time.Now()
		if err := r.Coordinator.RenewClaim(ctx, r.Config.Coordination.ClusterID, string(overlay.CapacityTypeComputeSavingsPlan)); err != nil {
			r.Logger.Error(err, "Failed to renew capacity claim", "overlay", computeOverlayName)
			if r.Metrics != nil {
				r.Metrics.RecordCoordinationError("renew_failed")
			}
		} else {
			r.Logger.V(1).Info("Renewed capacity claim", "overlay", computeOverlayName)
			if r.Metrics != nil {
				duration := time.Since(startTime).Seconds()
				r.Metrics.RecordCoordinationOperation("renew", duration)
			}
		}
	}
}
