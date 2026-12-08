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

package coordination_test

// Multi-cluster coordination integration tests.
//
// These tests simulate several Veneer controllers, each managing its own
// Kubernetes cluster, that all share one Compute Savings Plan. Every simulated
// cluster runs a real MetricsReconciler wired to:
//   - a shared mock Prometheus server, so all clusters observe the same Lumina
//     metrics (exactly what happens in production when clusters share an SP),
//   - a shared DynamoDB Local table, the real coordination backend,
//   - an isolated fake Kubernetes client, standing in for each cluster's API server.
//
// Without coordination every cluster would see the same remaining capacity and
// create an overlay, over-committing the Savings Plan N times over. These tests
// assert the cluster-wide invariant that coordination exists to provide: the sum
// of active claims never exceeds the capacity reported by Lumina.
//
// Requirements: DynamoDB Local on localhost:8000 (override with DYNAMODB_ENDPOINT).
//
//	docker run -d -p 8000:8000 amazon/dynamodb-local
//	./bin/go/bin/go test ./pkg/coordination/... -run MultiCluster -v
//
// The tests skip automatically when DynamoDB Local is unreachable so that
// `make test` keeps working on machines and CI runners without Docker.

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/go-logr/logr/testr"
	"github.com/nextdoor/veneer/internal/testutil"
	"github.com/nextdoor/veneer/pkg/config"
	"github.com/nextdoor/veneer/pkg/coordination"
	veneermetrics "github.com/nextdoor/veneer/pkg/metrics"
	"github.com/nextdoor/veneer/pkg/overlay"
	"github.com/nextdoor/veneer/pkg/prometheus"
	"github.com/nextdoor/veneer/pkg/reconciler"
	promclient "github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	karpenterv1alpha1 "sigs.k8s.io/karpenter/pkg/apis/v1alpha1"
)

const (
	mcTableName      = "veneer-multi-cluster-test"
	mcDefaultDynamo  = "http://localhost:8000"
	mcAccountID      = "123456789012"
	mcRegion         = "us-west-2"
	mcSavingsPlanARN = "arn:aws:savingsplans::123456789012:savingsplan/sp-multi-cluster-test"

	// mcNumClusters is the number of simulated clusters sharing one Savings Plan.
	mcNumClusters = 7

	// mcTotalCapacity is the remaining Compute SP capacity Lumina reports ($/hour).
	mcTotalCapacity = 100.0

	// mcClaimAmount is what each cluster claims: the reconciler claims
	// minRemainingCapacityDollars, so with $100 available exactly 2 clusters fit.
	mcClaimAmount = 50.0

	// mcExpectedWinners is how many clusters can hold a claim at once.
	mcExpectedWinners = int(mcTotalCapacity / mcClaimAmount)
)

// mcCapacityType is the coordination key the reconciler uses for Compute SP claims.
var mcCapacityType = string(overlay.CapacityTypeComputeSavingsPlan)

// mcCluster is one simulated cluster: its own Kubernetes API, its own reconciler,
// and a coordinator pointing at the shared DynamoDB table.
type mcCluster struct {
	id          string
	k8s         client.Client
	coordinator *coordination.DynamoDBCoordinator
	reconciler  *reconciler.MetricsReconciler

	cancel  context.CancelFunc
	done    chan struct{}
	running bool
}

// mcSuite owns the shared infrastructure for one test.
type mcSuite struct {
	t          *testing.T
	ctx        context.Context
	prometheus *testutil.MockPrometheusServer
	dynamo     *dynamodb.Client
	endpoint   string
	clusters   []*mcCluster
	mu         sync.Mutex
}

// timing controls how fast the simulated controllers run. Production uses
// minutes; tests shrink everything to seconds so scenarios finish quickly.
type timing struct {
	reconcile time.Duration
	claimTTL  time.Duration
	renewal   time.Duration
}

var defaultTiming = timing{
	reconcile: 500 * time.Millisecond,
	claimTTL:  10 * time.Second,
	renewal:   2 * time.Second,
}

// newMCSuite builds shared infrastructure and N clusters, or skips the test
// when DynamoDB Local is not available.
func newMCSuite(t *testing.T, n int, tm timing) *mcSuite {
	t.Helper()
	return newMCSuiteWithSpecs(t, tm, make([]clusterSpec, n))
}

// clusterSpec customizes one simulated cluster's coordination config.
type clusterSpec struct {
	priority string // "" leaves the config default (high)
	noBorrow bool   // disable borrowIdleCapacity (on by default)
}

// newMCSuiteWithSpecs builds one cluster per spec.
func newMCSuiteWithSpecs(t *testing.T, tm timing, specs []clusterSpec) *mcSuite {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping multi-cluster integration test in short mode")
	}

	endpoint := os.Getenv("DYNAMODB_ENDPOINT")
	if endpoint == "" {
		endpoint = mcDefaultDynamo
	}
	skipUnlessReachable(t, endpoint)

	// DynamoDB Local accepts any credentials, but the SDK refuses to sign
	// requests without some. Only set them when the environment has none.
	if os.Getenv("AWS_ACCESS_KEY_ID") == "" {
		t.Setenv("AWS_ACCESS_KEY_ID", "test")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	}

	ctx, cancel := context.WithCancel(context.Background())
	s := &mcSuite{
		t:          t,
		ctx:        ctx,
		prometheus: testutil.NewMockPrometheusServer(),
		endpoint:   endpoint,
	}

	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(mcRegion))
	require.NoError(t, err)
	s.dynamo = dynamodb.NewFromConfig(awsCfg, func(o *dynamodb.Options) {
		o.BaseEndpoint = aws.String(endpoint)
	})
	s.recreateTable()

	for i, spec := range specs {
		s.clusters = append(s.clusters, s.newCluster(fmt.Sprintf("cluster-%d", i+1), spec, tm))
	}

	// Cleanup runs even when an assertion calls t.FailNow, so reconciler
	// goroutines never leak into the next test and write to its table.
	t.Cleanup(func() {
		s.stop(s.clusters...)
		s.prometheus.Close()
		cancel()
	})
	return s
}

func skipUnlessReachable(t *testing.T, endpoint string) {
	t.Helper()
	u, err := url.Parse(endpoint)
	require.NoError(t, err, "invalid DYNAMODB_ENDPOINT %q", endpoint)
	conn, err := net.DialTimeout("tcp", u.Host, time.Second)
	if err != nil {
		t.Skipf("DynamoDB Local not reachable at %s (start it with: docker run -d -p 8000:8000 amazon/dynamodb-local): %v", endpoint, err)
	}
	_ = conn.Close()
}

// recreateTable drops and recreates the coordination table so every test
// starts with no claims. Schema mirrors the production table.
func (s *mcSuite) recreateTable() {
	s.t.Helper()
	ctx := s.ctx
	table := aws.String(mcTableName)

	if _, err := s.dynamo.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: table}); err == nil {
		_, err = s.dynamo.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: table})
		require.NoError(s.t, err)
		require.NoError(s.t, dynamodb.NewTableNotExistsWaiter(s.dynamo).
			Wait(ctx, &dynamodb.DescribeTableInput{TableName: table}, 30*time.Second))
	}

	throughput := &types.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(50), WriteCapacityUnits: aws.Int64(50)}
	_, err := s.dynamo.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName: table,
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("ClusterID"), KeyType: types.KeyTypeHash},
			{AttributeName: aws.String("CapacityType"), KeyType: types.KeyTypeRange},
		},
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("ClusterID"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("CapacityType"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("ClaimTimestamp"), AttributeType: types.ScalarAttributeTypeN},
		},
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{{
			IndexName: aws.String("CapacityTypeIndex"),
			KeySchema: []types.KeySchemaElement{
				{AttributeName: aws.String("CapacityType"), KeyType: types.KeyTypeHash},
				{AttributeName: aws.String("ClaimTimestamp"), KeyType: types.KeyTypeRange},
			},
			Projection:            &types.Projection{ProjectionType: types.ProjectionTypeAll},
			ProvisionedThroughput: throughput,
		}},
		BillingMode:           types.BillingModeProvisioned,
		ProvisionedThroughput: throughput,
	})
	require.NoError(s.t, err)
	require.NoError(s.t, dynamodb.NewTableExistsWaiter(s.dynamo).
		Wait(ctx, &dynamodb.DescribeTableInput{TableName: table}, 30*time.Second))
}

// loadClusterConfig builds the config through config.Load so the reconciler
// sees production defaults (95% utilization threshold, price adjustments,
// weights, naming) rather than zero values from a hand-built struct.
func (s *mcSuite) loadClusterConfig(clusterID string, spec clusterSpec, tm timing) *config.Config {
	s.t.Helper()
	yaml := fmt.Sprintf(`prometheusUrl: %q
aws:
  accountId: %q
  region: %q
overlays:
  reservedInstance:
    enabled: false
  ec2InstanceSavingsPlan:
    enabled: false
  computeSavingsPlan:
    enabled: true
    minRemainingCapacityDollars: %v
    minBelowThresholdDuration: 0s
preferences:
  enabled: false
coordination:
  backend: dynamodb
  clusterId: %q
  dynamodb:
    tableName: %q
    region: %q
    claimTTL: 10m
    renewalInterval: 5m
`, s.prometheus.URL, mcAccountID, mcRegion, mcClaimAmount, clusterID, mcTableName, mcRegion)
	if spec.priority != "" {
		yaml += fmt.Sprintf("  priority: %q\n", spec.priority)
	}
	if spec.noBorrow {
		yaml += "  borrowIdleCapacity: false\n"
	}

	path := filepath.Join(s.t.TempDir(), clusterID+".yaml")
	require.NoError(s.t, os.WriteFile(path, []byte(yaml), 0o600))
	cfg, err := config.Load(path)
	require.NoError(s.t, err)

	// Validation requires claimTTL >= 1m to protect production deployments.
	// Tests deliberately bypass that floor so expiry scenarios run in seconds.
	cfg.Coordination.DynamoDB.ClaimTTL = tm.claimTTL
	cfg.Coordination.DynamoDB.RenewalInterval = tm.renewal
	return cfg
}

func (s *mcSuite) newCluster(id string, spec clusterSpec, tm timing) *mcCluster {
	s.t.Helper()

	scheme := runtime.NewScheme()
	gv := schema.GroupVersion{Group: "karpenter.sh", Version: "v1alpha1"}
	scheme.AddKnownTypes(gv, &karpenterv1alpha1.NodeOverlay{}, &karpenterv1alpha1.NodeOverlayList{})
	metav1.AddToGroupVersion(scheme, gv)
	k8s := fake.NewClientBuilder().WithScheme(scheme).Build()

	cfg := s.loadClusterConfig(id, spec, tm)

	coord, err := coordination.NewDynamoDBCoordinator(coordination.DynamoDBConfig{
		TableName: mcTableName,
		Region:    mcRegion,
		ClusterID: id,
		ClaimTTL:  tm.claimTTL,
		Endpoint:  s.endpoint,
	})
	require.NoError(s.t, err)

	promClient, err := prometheus.NewClient(s.prometheus.URL, mcAccountID, mcRegion, testr.New(s.t))
	require.NoError(s.t, err)

	return &mcCluster{
		id:          id,
		k8s:         k8s,
		coordinator: coord,
		reconciler: &reconciler.MetricsReconciler{
			PrometheusClient: promClient,
			Config:           cfg,
			DecisionEngine:   overlay.NewDecisionEngine(cfg),
			Generator:        overlay.NewGenerator(),
			Coordinator:      coord,
			Client:           k8s,
			// testr only prints on failure or with -v, and prefixes nothing, so
			// include the cluster ID to make interleaved logs readable.
			Logger:   testr.New(s.t).WithValues("cluster", id),
			Metrics:  veneermetrics.NewMetrics(promclient.NewRegistry()),
			Interval: tm.reconcile,
		},
	}
}

// start launches reconcilers. All goroutines block on a shared gate so they
// begin their first reconcile together, maximizing contention on DynamoDB.
func (s *mcSuite) start(clusters ...*mcCluster) {
	s.t.Helper()
	gate := make(chan struct{})
	s.mu.Lock()
	for _, c := range clusters {
		require.False(s.t, c.running, "%s already running", c.id)
		ctx, cancel := context.WithCancel(s.ctx)
		c.cancel, c.done, c.running = cancel, make(chan struct{}), true
		go func(c *mcCluster) {
			defer close(c.done)
			<-gate
			_ = c.reconciler.Start(ctx)
		}(c)
	}
	s.mu.Unlock()
	close(gate)
}

// stop cancels reconcilers without any cleanup, which is exactly what a
// crashed controller looks like: overlay left in its cluster, claim left in
// DynamoDB until the TTL lapses.
func (s *mcSuite) stop(clusters ...*mcCluster) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range clusters {
		if !c.running {
			continue
		}
		c.cancel()
		<-c.done
		c.running = false
	}
}

func (s *mcSuite) runningClusters() []*mcCluster {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*mcCluster
	for _, c := range s.clusters {
		if c.running {
			out = append(out, c)
		}
	}
	return out
}

// overlayHolders returns the IDs of the given clusters that currently have a
// Veneer-managed NodeOverlay.
func (s *mcSuite) overlayHolders(clusters []*mcCluster) []string {
	s.t.Helper()
	var ids []string
	for _, c := range clusters {
		var list karpenterv1alpha1.NodeOverlayList
		require.NoError(s.t, c.k8s.List(s.ctx, &list))
		for _, o := range list.Items {
			if o.Labels[overlay.LabelManagedBy] == overlay.LabelManagedByValue {
				ids = append(ids, c.id)
				break
			}
		}
	}
	sort.Strings(ids)
	return ids
}

// activeClaimants returns cluster IDs holding an unexpired claim, read
// directly from DynamoDB rather than through the code under test.
func (s *mcSuite) activeClaimants() []string {
	s.t.Helper()
	var ids []string
	now := time.Now()
	for _, c := range s.clusters {
		claim, err := c.coordinator.GetMyClaim(s.ctx, c.id, mcCapacityType)
		require.NoError(s.t, err)
		if claim != nil && claim.ExpiresAt.After(now) {
			ids = append(ids, c.id)
		}
	}
	sort.Strings(ids)
	return ids
}

func (s *mcSuite) totalClaimed() float64 {
	s.t.Helper()
	total, err := s.clusters[0].coordinator.GetTotalClaimed(s.ctx, mcCapacityType)
	require.NoError(s.t, err)
	return total
}

// assertInvariant checks the property coordination guarantees: claims never
// exceed what Lumina reports as available, and no running cluster holds an
// overlay without a backing claim.
func (s *mcSuite) assertInvariant(capacity float64) {
	s.t.Helper()
	// Order matters: reconcilers claim before creating an overlay and delete the
	// overlay before releasing the claim, so reading overlays first and claims
	// second can never observe an overlay whose claim has not yet been written.
	holders := s.overlayHolders(s.runningClusters())
	claimants := s.activeClaimants()
	total := s.totalClaimed()

	require.LessOrEqualf(s.t, total, capacity+0.01,
		"over-provisioned: $%.2f/hour claimed of $%.2f/hour available (claimants=%v, overlays=%v)",
		total, capacity, claimants, holders)
	require.LessOrEqualf(s.t, len(holders), int(capacity/mcClaimAmount),
		"too many overlays: %v (claimants=%v)", holders, claimants)
	for _, h := range holders {
		require.Containsf(s.t, claimants, h, "%s has an overlay but no active claim (claimants=%v)", h, claimants)
	}
}

// waitFor polls cond until it returns true or the timeout elapses.
func (s *mcSuite) waitFor(timeout time.Duration, msg string, cond func() bool) {
	s.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	s.dump()
	s.t.Fatalf("timed out after %s waiting for: %s", timeout, msg)
}

// holdSteady asserts the overlay holders stay exactly `want` for the whole
// duration while the invariant holds. This catches flapping: an overlay that
// is created, deleted on the next reconcile, and recreated after that would
// pass a single snapshot check but fail here.
func (s *mcSuite) holdSteady(d time.Duration, capacity float64, want []string) {
	s.t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		s.assertInvariant(capacity)
		if got := s.overlayHolders(s.runningClusters()); !equalIDs(got, want) {
			s.dump()
			s.t.Fatalf("overlay holders changed while capacity was constant: want %v, got %v", want, got)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (s *mcSuite) dump() {
	s.t.Helper()
	s.t.Logf("--- coordination state ---")
	s.t.Logf("total claimed: $%.2f/hour", s.totalClaimed())
	for _, c := range s.clusters {
		claim, _ := c.coordinator.GetMyClaim(s.ctx, c.id, mcCapacityType)
		claimDesc := "none"
		if claim != nil {
			claimDesc = fmt.Sprintf("$%.2f expires in %s", claim.Amount, time.Until(claim.ExpiresAt).Round(time.Second))
		}
		s.t.Logf("  %s running=%v overlay=%v claim=%s",
			c.id, c.running, len(s.overlayHolders([]*mcCluster{c})) == 1, claimDesc)
	}
}

func equalIDs(a, b []string) bool {
	return strings.Join(a, ",") == strings.Join(b, ",")
}

// setCapacity publishes Lumina metrics describing one Compute Savings Plan
// with the given remaining capacity. Query strings must match those built in
// pkg/prometheus/client.go byte-for-byte, because the mock server does exact
// matching. The reconciler joins the commitment and remaining-capacity series
// by savings_plan_arn, so both must use the same ARN.
func (s *mcSuite) setCapacity(remaining float64) {
	now := time.Now().Unix()
	vector := func(labels string, value float64) string {
		return fmt.Sprintf(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{%s},"value":[%d,"%.2f"]}]}}`,
			labels, now, value)
	}
	spLabels := fmt.Sprintf(`"type":"compute","savings_plan_arn":%q,"account_id":%q,"instance_family":"","region":""`,
		mcSavingsPlanARN, mcAccountID)
	freshness := func(dataType string) string {
		return vector(fmt.Sprintf(`"account_id":%q,"data_type":%q`, mcAccountID, dataType), 45)
	}

	s.prometheus.SetMetrics(testutil.MetricFixture{
		fmt.Sprintf(`lumina_data_freshness_seconds{account_id="%s", data_type="savings_plans"}`, mcAccountID):      freshness("savings_plans"),
		fmt.Sprintf(`lumina_data_freshness_seconds{account_id="%s", data_type="reserved_instances"}`, mcAccountID): freshness("reserved_instances"),

		fmt.Sprintf(`savings_plan_utilization_percent{account_id="%s", type="compute"}`, mcAccountID): vector(spLabels, 80),

		fmt.Sprintf(`savings_plan_hourly_commitment{type="compute"} or savings_plan_hourly_commitment{type="ec2_instance", account_id="%s", region="%s"}`,
			mcAccountID, mcRegion): vector(spLabels, 500),

		fmt.Sprintf(`savings_plan_remaining_capacity{type="compute"} or savings_plan_remaining_capacity{type="ec2_instance", account_id="%s"}`,
			mcAccountID): vector(spLabels, remaining),
	})
}

// ============================================================================
// Scenarios
// ============================================================================

// TestMultiClusterBasicCapacityClaimingIntegration: seven clusters see $100/hour
// of shared Compute SP capacity and each wants $50/hour. Exactly two may hold
// overlays, and those two must keep them on subsequent reconciles.
func TestMultiClusterBasicCapacityClaimingIntegration(t *testing.T) {
	s := newMCSuite(t, mcNumClusters, defaultTiming)
	s.setCapacity(mcTotalCapacity)
	s.start(s.clusters...)

	s.waitFor(5*time.Second, fmt.Sprintf("%d clusters to hold overlays", mcExpectedWinners), func() bool {
		s.assertInvariant(mcTotalCapacity)
		return len(s.overlayHolders(s.clusters)) == mcExpectedWinners
	})

	winners := s.overlayHolders(s.clusters)
	assert.Equal(t, winners, s.activeClaimants(), "overlay holders and claim holders must match")
	assert.InDelta(t, mcTotalCapacity, s.totalClaimed(), 0.01)

	// Several reconcile intervals with unchanged capacity: winners must not churn.
	s.holdSteady(3*time.Second, mcTotalCapacity, winners)
}

// TestMultiClusterClaimExpirationIntegration: both winners crash. Their claims
// must stop counting once the TTL lapses, and two of the five waiting clusters
// take over the freed capacity without ever exceeding it.
func TestMultiClusterClaimExpirationIntegration(t *testing.T) {
	tm := timing{reconcile: 500 * time.Millisecond, claimTTL: 3 * time.Second, renewal: time.Second}
	s := newMCSuite(t, mcNumClusters, tm)
	s.setCapacity(mcTotalCapacity)
	s.start(s.clusters...)

	s.waitFor(5*time.Second, "initial winners", func() bool {
		return len(s.overlayHolders(s.clusters)) == mcExpectedWinners
	})
	firstWinners := s.overlayHolders(s.clusters)

	var crashed []*mcCluster
	for _, c := range s.clusters {
		if contains(firstWinners, c.id) {
			crashed = append(crashed, c)
		}
	}
	s.stop(crashed...)

	// Until the TTL lapses the crashed clusters' claims still occupy all capacity.
	s.holdSteady(tm.claimTTL/2, mcTotalCapacity, nil)

	s.waitFor(tm.claimTTL+5*time.Second, "survivors to take over expired capacity", func() bool {
		s.assertInvariant(mcTotalCapacity)
		return len(s.overlayHolders(s.runningClusters())) == mcExpectedWinners
	})
	for _, id := range s.overlayHolders(s.runningClusters()) {
		assert.NotContains(t, firstWinners, id)
	}
}

// TestMultiClusterClusterCrashIntegration: capacity for exactly one claim.
// The holder crashes without releasing; the standby must wait for the claim to
// expire, not grab capacity early, then take over.
func TestMultiClusterClusterCrashIntegration(t *testing.T) {
	tm := timing{reconcile: 500 * time.Millisecond, claimTTL: 4 * time.Second, renewal: time.Second}
	s := newMCSuite(t, 2, tm)
	holder, standby := s.clusters[0], s.clusters[1]
	s.setCapacity(mcClaimAmount)

	s.start(holder)
	s.waitFor(5*time.Second, "holder to claim", func() bool {
		return equalIDs(s.overlayHolders([]*mcCluster{holder}), []string{holder.id})
	})

	s.stop(holder)
	crashedAt := time.Now()
	s.start(standby)

	// Standby must stay out while the crashed holder's claim is still valid.
	s.holdSteady(tm.claimTTL/2, mcClaimAmount, nil)

	s.waitFor(tm.claimTTL+5*time.Second, "standby to take over", func() bool {
		s.assertInvariant(mcClaimAmount)
		return equalIDs(s.overlayHolders([]*mcCluster{standby}), []string{standby.id})
	})
	assert.GreaterOrEqual(t, time.Since(crashedAt), tm.claimTTL-time.Second,
		"standby took over before the crashed holder's claim could have expired")
	assert.Equal(t, []string{standby.id}, s.activeClaimants())
}

// TestMultiClusterClaimRenewalIntegration: a healthy holder must keep its claim
// alive well past the original TTL and keep its overlay the whole time.
func TestMultiClusterClaimRenewalIntegration(t *testing.T) {
	tm := timing{reconcile: 500 * time.Millisecond, claimTTL: 3 * time.Second, renewal: time.Second}
	s := newMCSuite(t, 1, tm)
	c := s.clusters[0]
	s.setCapacity(mcTotalCapacity)
	s.start(c)

	s.waitFor(5*time.Second, "initial claim", func() bool {
		return len(s.overlayHolders(s.clusters)) == 1
	})
	initial, err := c.coordinator.GetMyClaim(s.ctx, c.id, mcCapacityType)
	require.NoError(t, err)
	require.NotNil(t, initial)

	// Run for over two TTLs. Without renewal the claim would lapse mid-window.
	s.holdSteady(2*tm.claimTTL+time.Second, mcTotalCapacity, []string{c.id})

	renewed, err := c.coordinator.GetMyClaim(s.ctx, c.id, mcCapacityType)
	require.NoError(t, err)
	require.NotNil(t, renewed, "claim disappeared while overlay was active")
	assert.True(t, renewed.ExpiresAt.After(initial.ExpiresAt), "claim was never renewed")
	assert.True(t, renewed.ExpiresAt.After(time.Now()), "claim is expired")
}

// TestMultiClusterCapacityExhaustionIntegration: once Lumina reports less than
// the minimum claim, holders delete their overlays and release their claims so
// DynamoDB reflects reality immediately rather than after TTL expiry.
func TestMultiClusterCapacityExhaustionIntegration(t *testing.T) {
	s := newMCSuite(t, 2, defaultTiming)
	s.setCapacity(mcTotalCapacity)
	s.start(s.clusters...)

	s.waitFor(5*time.Second, "both clusters to claim", func() bool {
		return len(s.overlayHolders(s.clusters)) == 2
	})

	s.setCapacity(30)

	s.waitFor(5*time.Second, "overlays deleted and claims released", func() bool {
		return len(s.overlayHolders(s.clusters)) == 0 && len(s.activeClaimants()) == 0
	})
	assert.InDelta(t, 0, s.totalClaimed(), 0.01)
}

// TestMultiClusterConcurrentReconciliationIntegration: seven clusters
// reconciling every 100ms hammer DynamoDB concurrently. Check-then-write races
// would show up here as a third overlay or more than $100/hour claimed.
func TestMultiClusterConcurrentReconciliationIntegration(t *testing.T) {
	tm := timing{reconcile: 100 * time.Millisecond, claimTTL: 10 * time.Second, renewal: time.Second}
	s := newMCSuite(t, mcNumClusters, tm)
	s.setCapacity(mcTotalCapacity)
	s.start(s.clusters...)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		s.assertInvariant(mcTotalCapacity)
		time.Sleep(25 * time.Millisecond)
	}
	assert.Len(t, s.overlayHolders(s.clusters), mcExpectedWinners, "capacity should be fully used after settling")
}

func contains(ids []string, id string) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}

// ============================================================================
// Coordinator-level guarantees (DynamoDBCoordinator without reconcilers)
// ============================================================================

func claimReq(clusterID string, available float64, expiresIn time.Duration) coordination.ClaimRequest {
	return coordination.ClaimRequest{
		ClusterID:         clusterID,
		CapacityType:      mcCapacityType,
		RequestedAmount:   mcClaimAmount,
		AvailableCapacity: available,
		OverlayName:       "cost-aware-compute-sp-global",
		ExpiresAt:         time.Now().Add(expiresIn),
	}
}

// TestCoordinatorConcurrentClaimsIntegration fires every cluster's TryClaim at
// the same instant, several rounds in a row. A check-then-write race would let
// more than two $50 claims into $100 of capacity.
func TestCoordinatorConcurrentClaimsIntegration(t *testing.T) {
	s := newMCSuite(t, mcNumClusters, defaultTiming)

	for round := 0; round < 5; round++ {
		gate := make(chan struct{})
		var wg sync.WaitGroup
		var mu sync.Mutex
		var winners []string
		for _, c := range s.clusters {
			wg.Add(1)
			go func(c *mcCluster) {
				defer wg.Done()
				<-gate
				res, err := c.coordinator.TryClaim(s.ctx, claimReq(c.id, mcTotalCapacity, time.Minute))
				if !assert.NoError(t, err) {
					return
				}
				if res.Claimed {
					mu.Lock()
					winners = append(winners, c.id)
					mu.Unlock()
				} else {
					assert.Contains(t, res.Reason, "insufficient capacity")
				}
			}(c)
		}
		close(gate)
		wg.Wait()

		require.Lenf(t, winners, mcExpectedWinners, "round %d winners: %v", round, winners)
		require.InDelta(t, mcTotalCapacity, s.totalClaimed(), 0.01)
		for _, c := range s.clusters {
			require.NoError(t, c.coordinator.ReleaseClaim(s.ctx, c.id, mcCapacityType))
		}
	}
}

// TestCoordinatorRenewalRefusesInactiveClaimsIntegration: renewing must never
// create or revive a claim. Another cluster may already have counted an expired
// claim's capacity as free, so reviving it could over-commit.
func TestCoordinatorRenewalRefusesInactiveClaimsIntegration(t *testing.T) {
	s := newMCSuite(t, 1, defaultTiming)
	c := s.clusters[0]

	err := c.coordinator.RenewClaim(s.ctx, c.id, mcCapacityType)
	require.ErrorIs(t, err, coordination.ErrClaimNotHeld, "renewing a missing claim")
	claim, err := c.coordinator.GetMyClaim(s.ctx, c.id, mcCapacityType)
	require.NoError(t, err)
	require.Nil(t, claim, "renewal must not create a claim item")

	res, err := c.coordinator.TryClaim(s.ctx, claimReq(c.id, mcTotalCapacity, -2*time.Second))
	require.NoError(t, err)
	require.True(t, res.Claimed)

	err = c.coordinator.RenewClaim(s.ctx, c.id, mcCapacityType)
	require.ErrorIs(t, err, coordination.ErrClaimNotHeld, "renewing an expired claim")
	claim, err = c.coordinator.GetMyClaim(s.ctx, c.id, mcCapacityType)
	require.NoError(t, err)
	require.True(t, claim.ExpiresAt.Before(time.Now()), "expired claim must stay expired")
}

// TestCoordinatorReclaimsOwnExpiredClaimIntegration: a cluster that crashed
// and restarted finds its own stale item in the table. That item must not
// block it from claiming again once it has expired.
func TestCoordinatorReclaimsOwnExpiredClaimIntegration(t *testing.T) {
	s := newMCSuite(t, 1, defaultTiming)
	c := s.clusters[0]

	res, err := c.coordinator.TryClaim(s.ctx, claimReq(c.id, mcTotalCapacity, time.Minute))
	require.NoError(t, err)
	require.True(t, res.Claimed)

	res, err = c.coordinator.TryClaim(s.ctx, claimReq(c.id, mcTotalCapacity, time.Minute))
	require.NoError(t, err)
	assert.False(t, res.Claimed, "an active claim must not be duplicated")
	assert.Contains(t, res.Reason, "already exists")

	require.NoError(t, c.coordinator.ReleaseClaim(s.ctx, c.id, mcCapacityType))
	res, err = c.coordinator.TryClaim(s.ctx, claimReq(c.id, mcTotalCapacity, -2*time.Second))
	require.NoError(t, err)
	require.True(t, res.Claimed)

	res, err = c.coordinator.TryClaim(s.ctx, claimReq(c.id, mcTotalCapacity, time.Minute))
	require.NoError(t, err)
	assert.True(t, res.Claimed, "an expired claim must be replaceable")
	assert.InDelta(t, mcClaimAmount, s.totalClaimed(), 0.01)
}

// TestCoordinatorZeroCapacityDeniesIntegration: an unset AvailableCapacity
// must fail safe rather than be read as unlimited.
func TestCoordinatorZeroCapacityDeniesIntegration(t *testing.T) {
	s := newMCSuite(t, 1, defaultTiming)
	c := s.clusters[0]

	res, err := c.coordinator.TryClaim(s.ctx, claimReq(c.id, 0, time.Minute))
	require.NoError(t, err)
	assert.False(t, res.Claimed)
	assert.Contains(t, res.Reason, "insufficient capacity")
	assert.Zero(t, s.totalClaimed())
}

// ============================================================================
// Priority tiers
// ============================================================================

func priorityReq(clusterID string, available float64, priority string, ceiling float64) coordination.ClaimRequest {
	req := claimReq(clusterID, available, time.Minute)
	req.Priority = priority
	req.CapacityCeilingPercent = ceiling
	return req
}

// TestCoordinatorPriorityCeilingIntegration walks the admission rule step by
// step: a tier may only claim while total claims stay within its ceiling of
// available capacity, and the ceiling counts every tier's claims.
func TestCoordinatorPriorityCeilingIntegration(t *testing.T) {
	s := newMCSuite(t, 5, defaultTiming)
	low1, low2, medium, high1, high2 := s.clusters[0], s.clusters[1], s.clusters[2], s.clusters[3], s.clusters[4]
	claim := func(c *mcCluster, priority string, ceiling float64) *coordination.ClaimResult {
		t.Helper()
		res, err := c.coordinator.TryClaim(s.ctx, priorityReq(c.id, mcTotalCapacity, priority, ceiling))
		require.NoError(t, err)
		return res
	}

	// $100 available. Low (50%) may fill up to $50.
	res := claim(low1, "low", 50)
	require.True(t, res.Claimed, res.Reason)
	stored, err := low1.coordinator.GetMyClaim(s.ctx, low1.id, mcCapacityType)
	require.NoError(t, err)
	assert.Equal(t, "low", stored.Priority, "priority is recorded on the claim")

	res = claim(low2, "low", 50)
	assert.False(t, res.Claimed)
	assert.Equal(t, coordination.DenialPriorityCeiling, res.DeniedBy)
	assert.Contains(t, res.Reason, "reserved for higher-priority")

	res = claim(medium, "medium", 75)
	assert.False(t, res.Claimed, "medium (75%% = $75) cannot add $50 to $50")
	assert.Equal(t, coordination.DenialPriorityCeiling, res.DeniedBy)

	res = claim(high1, "high", 100)
	require.True(t, res.Claimed, "high may use the headroom lower tiers left: %s", res.Reason)

	res = claim(high2, "high", 100)
	assert.False(t, res.Claimed)
	assert.Equal(t, coordination.DenialInsufficientCapacity, res.DeniedBy, "pool is full, not merely reserved")
	assert.InDelta(t, mcTotalCapacity, s.totalClaimed(), 0.01)

	// Higher-tier claims count against lower ceilings too.
	for _, c := range s.clusters {
		require.NoError(t, c.coordinator.ReleaseClaim(s.ctx, c.id, mcCapacityType))
	}
	require.True(t, claim(high1, "high", 100).Claimed)
	res = claim(low1, "low", 50)
	assert.False(t, res.Claimed, "low ceiling already reached by a high-priority claim")
	assert.Equal(t, coordination.DenialPriorityCeiling, res.DeniedBy)

	// An unset ceiling means no priority restriction.
	assert.True(t, claim(high2, "", 0).Claimed)
}

// TestCoordinatorPriorityConcurrentIntegration: four low and three high
// clusters claim at the same instant against $150 (three $50 slots). Whatever
// the interleaving, the pool fills, and at most one low cluster gets in
// because low may only fill up to 50% ($75).
func TestCoordinatorPriorityConcurrentIntegration(t *testing.T) {
	s := newMCSuite(t, mcNumClusters, defaultTiming)
	const capacity = 150.0
	isLow := func(i int) bool { return i < 4 }

	for round := 0; round < 5; round++ {
		gate := make(chan struct{})
		var wg sync.WaitGroup
		var mu sync.Mutex
		var lows, highs int
		for i, c := range s.clusters {
			priority, ceiling := "high", 100.0
			if isLow(i) {
				priority, ceiling = "low", 50.0
			}
			wg.Add(1)
			go func(c *mcCluster, priority string, ceiling float64) {
				defer wg.Done()
				<-gate
				res, err := c.coordinator.TryClaim(s.ctx, priorityReq(c.id, capacity, priority, ceiling))
				if !assert.NoError(t, err) || !res.Claimed {
					return
				}
				mu.Lock()
				defer mu.Unlock()
				if priority == "low" {
					lows++
				} else {
					highs++
				}
			}(c, priority, ceiling)
		}
		close(gate)
		wg.Wait()

		require.LessOrEqualf(t, lows, 1, "round %d: low clusters exceeded their 50%% ceiling", round)
		require.Equalf(t, 3, lows+highs, "round %d: pool should fill (lows=%d highs=%d)", round, lows, highs)
		require.InDelta(t, capacity, s.totalClaimed(), 0.01)
		for _, c := range s.clusters {
			require.NoError(t, c.coordinator.ReleaseClaim(s.ctx, c.id, mcCapacityType))
		}
	}
}

// TestMultiClusterPriorityTiersIntegration: the headline scenario with real
// reconcilers. Four low-priority clusters start first and would take all three
// slots of $150 without priorities; with a 50% ceiling only one gets in. Three
// high-priority clusters started later fill the reserved headroom, and the
// result stays stable.
func TestMultiClusterPriorityTiersIntegration(t *testing.T) {
	const capacity = 150.0
	// Strict reservation: borrowing is disabled so the headroom stays reserved.
	low, high := clusterSpec{priority: "low", noBorrow: true}, clusterSpec{priority: "high"}
	s := newMCSuiteWithSpecs(t, defaultTiming, []clusterSpec{low, low, low, low, high, high, high})
	lows, highs := s.clusters[:4], s.clusters[4:]
	s.setCapacity(capacity)

	s.start(lows...)
	s.waitFor(5*time.Second, "one low-priority cluster to claim", func() bool {
		s.assertInvariant(capacity)
		return len(s.overlayHolders(lows)) == 1
	})
	lowWinner := s.overlayHolders(lows)
	// Capacity remains, but it's reserved: the other lows must keep waiting.
	s.holdSteady(2*time.Second, capacity, lowWinner)

	s.start(highs...)
	s.waitFor(5*time.Second, "high-priority clusters to fill reserved headroom", func() bool {
		s.assertInvariant(capacity)
		return len(s.overlayHolders(s.clusters)) == 3
	})

	holders := s.overlayHolders(s.clusters)
	assert.Len(t, s.overlayHolders(lows), 1, "still exactly one low-priority holder")
	assert.Len(t, s.overlayHolders(highs), 2, "two high-priority holders")
	assert.InDelta(t, capacity, s.totalClaimed(), 0.01)
	s.holdSteady(3*time.Second, capacity, holders)
}

// ============================================================================
// Borrowing idle headroom
// ============================================================================

// TestCoordinatorBorrowingIntegration walks the borrowing rules against $150
// of capacity with a low tier capped at 50% ($75):
//   - low clusters fill their share normally, then borrow above it while no
//     higher tier is waiting; strict (non-borrowing) requests are still denied,
//   - a higher-tier denial records demand, which blocks new borrowing,
//   - demand expires on its own, and a successful claim clears it immediately.
func TestCoordinatorBorrowingIntegration(t *testing.T) {
	// Short claimTTL also shortens demandTTL (it defaults to claimTTL).
	tm := timing{reconcile: 500 * time.Millisecond, claimTTL: 2 * time.Second, renewal: time.Second}
	s := newMCSuite(t, 4, tm)
	low1, low2, low3, high := s.clusters[0], s.clusters[1], s.clusters[2], s.clusters[3]
	const capacity = 150.0
	claim := func(c *mcCluster, priority string, ceiling float64, borrow bool) *coordination.ClaimResult {
		t.Helper()
		req := priorityReq(c.id, capacity, priority, ceiling)
		req.AllowBorrowing = borrow
		res, err := c.coordinator.TryClaim(s.ctx, req)
		require.NoError(t, err)
		return res
	}
	higherDemand := func(c *mcCluster, ceiling float64) bool {
		t.Helper()
		waiting, err := c.coordinator.HigherPriorityDemand(s.ctx, mcCapacityType, ceiling)
		require.NoError(t, err)
		return waiting
	}
	release := func(c *mcCluster) {
		t.Helper()
		require.NoError(t, c.coordinator.ReleaseClaim(s.ctx, c.id, mcCapacityType))
	}

	res := claim(low1, "low", 50, true)
	require.True(t, res.Claimed, res.Reason)
	assert.False(t, res.Borrowed, "$50 fits within the low tier's $75 share")

	res = claim(low2, "low", 50, true)
	require.True(t, res.Claimed, res.Reason)
	assert.True(t, res.Borrowed, "$100 exceeds the $75 share, so this is borrowed")
	stored, err := low2.coordinator.GetMyClaim(s.ctx, low2.id, mcCapacityType)
	require.NoError(t, err)
	assert.True(t, stored.Borrowed, "borrowed flag is persisted")

	res = claim(low3, "low", 50, false)
	assert.False(t, res.Claimed, "strict requests never borrow")
	assert.Equal(t, coordination.DenialPriorityCeiling, res.DeniedBy)
	assert.False(t, higherDemand(low1, 50), "a same-tier denial does not count as higher-priority demand")

	require.True(t, claim(low3, "low", 50, true).Borrowed)

	// Pool is full. The high cluster is denied and records demand.
	res = claim(high, "high", 100, true)
	assert.Equal(t, coordination.DenialInsufficientCapacity, res.DeniedBy)
	assert.True(t, higherDemand(low1, 50), "low borrowers must see high demand")
	assert.False(t, higherDemand(high, 100), "nobody outranks the high tier")

	// A borrower gives capacity back; another low cluster may not re-borrow it
	// while the high cluster is still waiting.
	release(low3)
	res = claim(low3, "low", 50, true)
	assert.False(t, res.Claimed)
	assert.Equal(t, coordination.DenialPriorityCeiling, res.DeniedBy)
	assert.Contains(t, res.Reason, "higher-priority cluster is waiting")

	// Demand lapses when the high cluster stops asking (crashed or satisfied elsewhere).
	time.Sleep(tm.claimTTL + 1500*time.Millisecond)
	assert.False(t, higherDemand(low1, 50), "demand should have expired")
	require.True(t, claim(low3, "low", 50, true).Borrowed, "borrowing resumes after demand expires")

	// A successful claim clears the claimant's own demand right away.
	assert.Equal(t, coordination.DenialInsufficientCapacity, claim(high, "high", 100, true).DeniedBy)
	require.True(t, higherDemand(low1, 50))
	release(low3)
	require.True(t, claim(high, "high", 100, true).Claimed)
	assert.False(t, higherDemand(low1, 50), "satisfied demand must stop blocking borrowers")
	assert.InDelta(t, capacity, s.totalClaimed(), 0.01)
}

// TestMultiClusterBorrowingIntegration: with borrowing on (the default), four
// low-priority clusters use all three $50 slots of $150 while nobody else needs
// them. When three high-priority clusters arrive, the two borrowed slots are
// handed back within a reconcile and the low cluster within its own share keeps
// its claim. Capacity is never over-committed during the handover.
func TestMultiClusterBorrowingIntegration(t *testing.T) {
	const capacity = 150.0
	low, high := clusterSpec{priority: "low"}, clusterSpec{priority: "high"}
	s := newMCSuiteWithSpecs(t, defaultTiming, []clusterSpec{low, low, low, low, high, high, high})
	lows, highs := s.clusters[:4], s.clusters[4:]
	s.setCapacity(capacity)

	s.start(lows...)
	s.waitFor(5*time.Second, "low-priority clusters to fill idle capacity", func() bool {
		s.assertInvariant(capacity)
		return len(s.overlayHolders(lows)) == 3
	})
	s.holdSteady(2*time.Second, capacity, s.overlayHolders(lows))

	borrowedBy := func() (borrowed, own []string) {
		for _, c := range lows {
			claim, err := c.coordinator.GetMyClaim(s.ctx, c.id, mcCapacityType)
			require.NoError(t, err)
			if claim == nil || claim.ExpiresAt.Before(time.Now()) {
				continue
			}
			if claim.Borrowed {
				borrowed = append(borrowed, c.id)
			} else {
				own = append(own, c.id)
			}
		}
		return borrowed, own
	}
	borrowed, own := borrowedBy()
	require.Len(t, borrowed, 2, "two of the three low claims are borrowed")
	require.Len(t, own, 1)

	s.start(highs...)
	s.waitFor(10*time.Second, "borrowed capacity handed to high-priority clusters", func() bool {
		s.assertInvariant(capacity)
		return len(s.overlayHolders(lows)) == 1 && len(s.overlayHolders(highs)) == 2
	})
	assert.Equal(t, own, s.overlayHolders(lows), "the low cluster within its own share keeps its claim")
	assert.InDelta(t, capacity, s.totalClaimed(), 0.01)

	// The third high cluster keeps being denied and keeps demand alive, so the
	// lows must not re-borrow: the split stays put.
	s.holdSteady(3*time.Second, capacity, s.overlayHolders(s.clusters))
}
