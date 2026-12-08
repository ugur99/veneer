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

// Package config provides configuration management for the Veneer controller.
//
// Configuration can be loaded from YAML files or environment variables.
// Uses Viper for robust configuration management with automatic env binding.
package config

import (
	"fmt"
	"math"
	"os"
	"regexp"
	"time"

	"github.com/spf13/viper"
	"k8s.io/apimachinery/pkg/util/validation"
)

// Configuration key constants for viper SetDefault and BindEnv calls.
const (
	KeyPrometheusURL                                = "prometheusUrl"
	KeyLogLevel                                     = "logLevel"
	KeyMetricsBindAddress                           = "metricsBindAddress"
	KeyHealthProbeBindAddress                       = "healthProbeBindAddress"
	KeyAWSAccountID                                 = "aws.accountId"
	KeyAWSRegion                                    = "aws.region"
	KeyOverlayDisabled                              = "overlays.disabled"
	KeyOverlayUtilizationThreshold                  = "overlays.utilizationThreshold"
	KeyOverlayReservedInstanceEnabled               = "overlays.reservedInstance.enabled"
	KeyOverlayReservedInstancePriceAdjustment       = "overlays.reservedInstance.priceAdjustment"
	KeyOverlayEC2InstanceSavingsPlanEnabled         = "overlays.ec2InstanceSavingsPlan.enabled"
	KeyOverlayEC2InstanceSavingsPlanPriceAdjustment = "overlays.ec2InstanceSavingsPlan.priceAdjustment"
	KeyOverlayComputeSavingsPlanEnabled             = "overlays.computeSavingsPlan.enabled"
	KeyOverlayComputeSavingsPlanPriceAdjustment     = "overlays.computeSavingsPlan.priceAdjustment"
	KeyOverlayComputeSPMinRemainingCapacityDollars  = "overlays.computeSavingsPlan.minRemainingCapacityDollars"
	KeyOverlayComputeSPMinBelowThresholdDuration    = "overlays.computeSavingsPlan.minBelowThresholdDuration"
	KeyOverlayWeightReservedInstance                = "overlays.weights.reservedInstance"
	KeyOverlayWeightEC2InstanceSavingsPlan          = "overlays.weights.ec2InstanceSavingsPlan"
	KeyOverlayWeightComputeSavingsPlan              = "overlays.weights.computeSavingsPlan"
	KeyOverlayNamingReservedInstancePrefix          = "overlays.naming.reservedInstancePrefix"
	KeyOverlayNamingEC2InstanceSPPrefix             = "overlays.naming.ec2InstanceSavingsPlanPrefix"
	KeyOverlayNamingComputeSPPrefix                 = "overlays.naming.computeSavingsPlanPrefix"
	KeyPreferencesEnabled                           = "preferences.enabled"
	KeyCoordinationBackend                          = "coordination.backend"
	KeyCoordinationClusterID                        = "coordination.clusterId"
	KeyCoordinationPriority                         = "coordination.priority"
	KeyCoordinationPriorityCeilingPercent           = "coordination.priorityCeilingPercent"
	KeyCoordinationBorrowIdleCapacity               = "coordination.borrowIdleCapacity"
	KeyCoordinationDynamoDBDemandTTL                = "coordination.dynamodb.demandTTL"
	KeyCoordinationDynamoDBTableName                = "coordination.dynamodb.tableName"
	KeyCoordinationDynamoDBRegion                   = "coordination.dynamodb.region"
	KeyCoordinationDynamoDBRoleArn                  = "coordination.dynamodb.roleArn"
	KeyCoordinationDynamoDBClaimTTL                 = "coordination.dynamodb.claimTTL"
	KeyCoordinationDynamoDBRenewalInterval          = "coordination.dynamodb.renewalInterval"
)

// Environment variable name constants.
const (
	EnvPrometheusURL                                = "VENEER_PROMETHEUS_URL"
	EnvLogLevel                                     = "VENEER_LOG_LEVEL"
	EnvMetricsBindAddress                           = "VENEER_METRICS_BIND_ADDRESS"
	EnvHealthProbeBindAddress                       = "VENEER_HEALTH_PROBE_BIND_ADDRESS"
	EnvAWSAccountID                                 = "VENEER_AWS_ACCOUNT_ID"
	EnvAWSRegion                                    = "VENEER_AWS_REGION"
	EnvOverlayDisabled                              = "VENEER_OVERLAY_DISABLED"
	EnvOverlayReservedInstanceEnabled               = "VENEER_OVERLAY_RESERVED_INSTANCE_ENABLED"
	EnvOverlayReservedInstancePriceAdjustment       = "VENEER_OVERLAY_RESERVED_INSTANCE_PRICE_ADJUSTMENT"
	EnvOverlayEC2InstanceSavingsPlanEnabled         = "VENEER_OVERLAY_EC2_INSTANCE_SAVINGS_PLAN_ENABLED"
	EnvOverlayEC2InstanceSavingsPlanPriceAdjustment = "VENEER_OVERLAY_EC2_INSTANCE_SAVINGS_PLAN_PRICE_ADJUSTMENT"
	EnvOverlayComputeSavingsPlanEnabled             = "VENEER_OVERLAY_COMPUTE_SAVINGS_PLAN_ENABLED"
	EnvOverlayComputeSavingsPlanPriceAdjustment     = "VENEER_OVERLAY_COMPUTE_SAVINGS_PLAN_PRICE_ADJUSTMENT"
	EnvOverlayComputeSPMinRemainingCapacityDollars  = "VENEER_OVERLAY_COMPUTE_SAVINGS_PLAN_MIN_REMAINING_CAPACITY_DOLLARS"
	EnvOverlayComputeSPMinBelowThresholdDuration    = "VENEER_OVERLAY_COMPUTE_SAVINGS_PLAN_MIN_BELOW_THRESHOLD_DURATION"
	EnvCoordinationBackend                          = "VENEER_COORDINATION_BACKEND"
	EnvCoordinationClusterID                        = "VENEER_COORDINATION_CLUSTER_ID"
	EnvCoordinationPriority                         = "VENEER_COORDINATION_PRIORITY"
	EnvCoordinationPriorityCeilingPercent           = "VENEER_COORDINATION_PRIORITY_CEILING_PERCENT"
	EnvCoordinationBorrowIdleCapacity               = "VENEER_COORDINATION_BORROW_IDLE_CAPACITY"
	EnvCoordinationDynamoDBDemandTTL                = "VENEER_COORDINATION_DYNAMODB_DEMAND_TTL"
	EnvCoordinationDynamoDBTableName                = "VENEER_COORDINATION_DYNAMODB_TABLE_NAME"
	EnvCoordinationDynamoDBRegion                   = "VENEER_COORDINATION_DYNAMODB_REGION"
	EnvCoordinationDynamoDBRoleArn                  = "VENEER_COORDINATION_DYNAMODB_ROLE_ARN"
	EnvCoordinationDynamoDBClaimTTL                 = "VENEER_COORDINATION_DYNAMODB_CLAIM_TTL"
	EnvCoordinationDynamoDBRenewalInterval          = "VENEER_COORDINATION_DYNAMODB_RENEWAL_INTERVAL"
	EnvPrefix                                       = "VENEER"
)

// Default configuration values.
const (
	DefaultPrometheusURL                                = "http://prometheus:9090"
	DefaultLogLevel                                     = "info"
	DefaultMetricsBindAddress                           = ":8080"
	DefaultHealthProbeBindAddress                       = ":8081"
	DefaultOverlayUtilizationThreshold                  = 95.0 // Delete overlays at 95% utilization
	DefaultOverlayReservedInstanceEnabled               = true
	DefaultOverlayReservedInstancePriceAdjustment       = "-90%"
	DefaultOverlayEC2InstanceSavingsPlanEnabled         = true
	DefaultOverlayEC2InstanceSavingsPlanPriceAdjustment = "-90%"
	DefaultOverlayComputeSavingsPlanEnabled             = true
	DefaultOverlayComputeSavingsPlanPriceAdjustment     = "-50%"
	DefaultOverlayComputeSPMinRemainingCapacityDollars  = 50.0
	DefaultOverlayComputeSPMinBelowThresholdDuration    = 15 * time.Minute
	DefaultOverlayWeightReservedInstance                = 30                      // Highest priority (most specific)
	DefaultOverlayWeightEC2InstanceSavingsPlan          = 20                      // Medium priority (family-specific)
	DefaultOverlayWeightComputeSavingsPlan              = 10                      // Lowest priority (global)
	DefaultOverlayNamingReservedInstancePrefix          = "cost-aware-ri"         // RI overlay name prefix
	DefaultOverlayNamingEC2InstanceSPPrefix             = "cost-aware-ec2-sp"     // EC2 Instance SP overlay name prefix
	DefaultOverlayNamingComputeSPPrefix                 = "cost-aware-compute-sp" // Compute SP overlay name prefix
	DefaultPreferencesEnabled                           = true
	DefaultCoordinationPriority                         = PriorityHigh // Unrestricted, matching pre-priority behavior
	DefaultCoordinationBorrowIdleCapacity               = true
	DefaultCoordinationDynamoDBClaimTTL                 = 10 * time.Minute // Claim expires after 10 minutes
	DefaultCoordinationDynamoDBDemandTTL                = 10 * time.Minute // 2x the reconcile interval
	DefaultCoordinationDynamoDBRenewalInterval          = 5 * time.Minute  // Renew claims every 5 minutes
)

// Coordination priority tiers. A cluster may only claim Savings Plan capacity
// while the total claimed by all clusters stays within its tier's ceiling
// percentage of the available capacity. Lower tiers stop claiming earlier,
// leaving headroom that only higher tiers can use.
const (
	PriorityHigh   = "high"
	PriorityMedium = "medium"
	PriorityLow    = "low"
)

// priorityCeilingPercents are the default ceilings per tier. They are deliberately
// coarse: the goal is a predictable reserve for important clusters, not a
// precise allocation. Operators can override a cluster's ceiling directly.
var priorityCeilingPercents = map[string]float64{
	PriorityHigh:   100,
	PriorityMedium: 75,
	PriorityLow:    50,
}

// Config represents the complete controller configuration.
type Config struct {
	// PrometheusURL is the URL of the Prometheus server to query for Lumina metrics.
	PrometheusURL string `yaml:"prometheusUrl,omitempty"`

	// LogLevel controls the verbosity of logs.
	// Valid values: debug, info, warn, error
	LogLevel string `yaml:"logLevel,omitempty"`

	// MetricsBindAddress is the address the metrics endpoint binds to.
	MetricsBindAddress string `yaml:"metricsBindAddress,omitempty"`

	// HealthProbeBindAddress is the address the health probe endpoint binds to.
	HealthProbeBindAddress string `yaml:"healthProbeBindAddress,omitempty"`

	// AWS contains AWS-specific configuration for the cluster context.
	AWS AWSConfig `yaml:"aws,omitempty"`

	// Overlays configures NodeOverlay lifecycle behavior.
	Overlays OverlayManagementConfig `yaml:"overlays,omitempty"`

	// Preferences configures instance preference overlay behavior.
	Preferences PreferencesConfig `yaml:"preferences,omitempty"`

	// Coordination configures distributed coordination for multi-cluster deployments.
	// When enabled, multiple Veneer instances can coordinate capacity claims to prevent
	// over-provisioning when sharing Savings Plans or Reserved Instances across clusters.
	Coordination CoordinationConfig `yaml:"coordination,omitempty"`
}

// PreferencesConfig controls preference-based NodeOverlay generation.
//
// Preferences allow users to express instance type preferences via NodePool annotations.
// Veneer watches NodePools and generates NodeOverlays with priceAdjustment to influence
// Karpenter's provisioning decisions.
type PreferencesConfig struct {
	// Enabled controls whether preference-based overlays are processed.
	// When false, the NodePool reconciler will not generate overlays from
	// veneer.io/preference.N annotations.
	//
	// Default: true (preferences are enabled)
	Enabled bool `yaml:"enabled,omitempty"`
}

// AWSConfig contains AWS-specific configuration for scoping Savings Plans and Reserved Instances.
//
// Lumina typically monitors multiple AWS accounts and regions. Veneer needs to know which
// account and region THIS cluster runs in so it only creates NodeOverlays for capacity that
// will actually apply to instances launched in this cluster.
type AWSConfig struct {
	// AccountID is the AWS account ID where this Kubernetes cluster runs.
	// This is used to filter Prometheus queries to only return RIs and SPs from this account.
	//
	// REQUIRED: Must be set via config file or VENEER_AWS_ACCOUNT_ID env var.
	//
	// Example: "123456789012"
	AccountID string `yaml:"accountId,omitempty"`

	// Region is the AWS region where this Kubernetes cluster runs.
	// This is used to filter Prometheus queries and NodeOverlay selectors to only
	// target capacity in this region.
	//
	// REQUIRED: Must be set via config file or VENEER_AWS_REGION env var.
	//
	// Example: "us-west-2"
	Region string `yaml:"region,omitempty"`
}

// OverlayManagementConfig controls when overlays are created/deleted based on capacity utilization.
//
// Overlays are created when Savings Plans or Reserved Instances have available capacity,
// making Karpenter prefer on-demand instances that will receive pre-paid coverage.
// Overlays are deleted when capacity is exhausted (at utilization threshold).
type OverlayManagementConfig struct {
	// Disabled controls whether NodeOverlays are active or inactive.
	// When true, overlays are created with an impossible requirement that prevents
	// them from matching any nodes. This allows testing overlay creation without
	// affecting Karpenter's provisioning decisions.
	//
	// Default: false (overlays are active)
	Disabled bool `yaml:"disabled,omitempty"`

	// UtilizationThreshold is the SP/RI utilization percentage at which overlays are deleted.
	// When utilization reaches this threshold, overlays are removed to prevent over-provisioning
	// beyond available pre-paid capacity.
	//
	// Default: 95.0 (delete overlays at 95% utilization)
	// Valid range: 0-100
	UtilizationThreshold float64 `yaml:"utilizationThreshold,omitempty"`

	// ReservedInstance configures instance-type-specific Reserved Instance overlays.
	ReservedInstance CapacityOverlayConfig `yaml:"reservedInstance,omitempty"`

	// EC2InstanceSavingsPlan configures family-specific EC2 Instance Savings Plan overlays.
	EC2InstanceSavingsPlan CapacityOverlayConfig `yaml:"ec2InstanceSavingsPlan,omitempty"`

	// ComputeSavingsPlan configures the broad Compute Savings Plan overlay, including
	// safeguards that limit where and when it can influence Karpenter.
	ComputeSavingsPlan ComputeSavingsPlanOverlayConfig `yaml:"computeSavingsPlan,omitempty"`

	// Weights controls overlay precedence when multiple overlays target the same instances.
	// Higher weights win. Reserved Instances (most specific) should have highest weight,
	// followed by EC2 Instance SPs (family-specific), then Compute SPs (global).
	Weights OverlayWeightsConfig `yaml:"weights,omitempty"`

	// Naming controls overlay naming conventions.
	Naming OverlayNamingConfig `yaml:"naming,omitempty"`
}

// CapacityOverlayConfig controls a capacity-specific overlay type.
type CapacityOverlayConfig struct {
	// Enabled controls whether Veneer creates overlays for this capacity type.
	Enabled bool `yaml:"enabled,omitempty"`

	// PriceAdjustment is the relative discount applied to matching on-demand offerings.
	// It must be a percentage strictly between -100% and 0% so price ordering is
	// preserved while the covered capacity remains preferred.
	PriceAdjustment string `yaml:"priceAdjustment,omitempty"`
}

// ComputeSavingsPlanOverlayConfig controls Compute Savings Plan overlays.
type ComputeSavingsPlanOverlayConfig struct {
	// Enabled controls whether Veneer creates Compute Savings Plan overlays.
	Enabled bool `yaml:"enabled,omitempty"`

	// PriceAdjustment is the relative discount applied to matching on-demand offerings.
	PriceAdjustment string `yaml:"priceAdjustment,omitempty"`

	// NodePoolSelector optionally restricts the overlay to explicitly named NodePools.
	NodePoolSelector NodePoolSelectorConfig `yaml:"nodePoolSelector,omitempty"`

	// MinRemainingCapacityDollars is the minimum remaining hourly commitment required
	// before the Compute Savings Plan overlay becomes eligible for creation.
	MinRemainingCapacityDollars float64 `yaml:"minRemainingCapacityDollars,omitempty"`

	// MinBelowThresholdDuration is how long capacity must remain below the utilization
	// threshold and above the capacity floor before the overlay is created.
	MinBelowThresholdDuration time.Duration `yaml:"minBelowThresholdDuration,omitempty"`
}

// NodePoolSelectorConfig scopes an overlay to specific Karpenter NodePool names.
type NodePoolSelectorConfig struct {
	// Names is an explicit allowlist of NodePool names. An empty list targets all NodePools.
	Names []string `yaml:"names,omitempty"`
}

// OverlayWeightsConfig defines precedence for different capacity types.
//
// Weight determines which overlay takes effect when multiple overlays target the same instances.
// The overlay with the highest weight wins. This ensures more specific capacity (RIs) takes
// precedence over less specific capacity (global Compute SPs).
type OverlayWeightsConfig struct {
	// ReservedInstance weight for RI-backed overlays (instance-type specific).
	// Default: 30 (highest priority)
	ReservedInstance int `yaml:"reservedInstance,omitempty"`

	// EC2InstanceSavingsPlan weight for EC2 Instance SP overlays (family-specific).
	// Default: 20 (medium priority)
	EC2InstanceSavingsPlan int `yaml:"ec2InstanceSavingsPlan,omitempty"`

	// ComputeSavingsPlan weight for Compute SP overlays (global, all families).
	// Default: 10 (lowest priority)
	ComputeSavingsPlan int `yaml:"computeSavingsPlan,omitempty"`
}

// OverlayNamingConfig controls overlay naming conventions.
//
// This allows customization of overlay names to avoid conflicts with other systems
// or to match organizational naming standards.
type OverlayNamingConfig struct {
	// ReservedInstancePrefix is the prefix for RI-backed overlay names.
	// Default: "cost-aware-ri"
	// Example with default: "cost-aware-ri-m5-xlarge-us-west-2"
	ReservedInstancePrefix string `yaml:"reservedInstancePrefix,omitempty"`

	// EC2InstanceSavingsPlanPrefix is the prefix for EC2 Instance SP overlay names.
	// Default: "cost-aware-ec2-sp"
	// Example with default: "cost-aware-ec2-sp-m5-us-west-2"
	EC2InstanceSavingsPlanPrefix string `yaml:"ec2InstanceSavingsPlanPrefix,omitempty"`

	// ComputeSavingsPlanPrefix is the prefix for Compute SP overlay names.
	// Default: "cost-aware-compute-sp"
	// Example with default: "cost-aware-compute-sp-global"
	ComputeSavingsPlanPrefix string `yaml:"computeSavingsPlanPrefix,omitempty"`
}

// CoordinationConfig controls distributed coordination for multi-cluster deployments.
//
// In multi-cluster environments where multiple Veneer instances share the same Savings Plans
// or Reserved Instances (via shared Prometheus/Lumina metrics), coordination prevents
// over-provisioning by ensuring clusters atomically claim capacity before creating overlays.
//
// When disabled (backend: ""), each cluster operates independently (single-cluster mode).
type CoordinationConfig struct {
	// Backend specifies the coordination backend type.
	// Supported values: "dynamodb", "" (empty = disabled, single-cluster mode)
	// Default: "" (disabled)
	Backend string `yaml:"backend,omitempty"`

	// ClusterID uniquely identifies this cluster across all coordinating instances.
	// REQUIRED when coordination is enabled (backend != "").
	// Must be a valid DNS-1123 label (lowercase alphanumeric plus hyphens).
	//
	// Examples: "prod-us-west-2-cluster-1", "staging-eu-west-1"
	ClusterID string `yaml:"clusterId,omitempty"`

	// Priority is this cluster's tier: "high", "medium" or "low".
	// Default: "high" (may fill 100% of available capacity, i.e. no restriction).
	//
	// Priority only affects admission of new claims. Claims already held are
	// never taken away from a lower-priority cluster.
	Priority string `yaml:"priority,omitempty"`

	// PriorityCeilingPercent overrides the tier's default ceiling (high=100,
	// medium=75, low=50). This cluster may only claim while total claims across
	// all clusters stay within this percentage of available capacity.
	// Zero means "use the tier default". Valid range when set: (0, 100].
	PriorityCeilingPercent float64 `yaml:"priorityCeilingPercent,omitempty"`

	// BorrowIdleCapacity lets this cluster claim beyond its priority ceiling while
	// no higher-priority cluster is asking for capacity. Borrowed claims are given
	// back (overlay deleted, claim released) on the next reconcile after a
	// higher-priority cluster is denied capacity.
	// Default: true when loaded from config. Has no effect for the high tier,
	// whose ceiling is already 100%.
	BorrowIdleCapacity bool `yaml:"borrowIdleCapacity,omitempty"`

	// DynamoDB configuration (used when backend: "dynamodb")
	DynamoDB DynamoDBCoordinationConfig `yaml:"dynamodb,omitempty"`
}

// CapacityCeilingPercent returns the effective ceiling for this cluster: the
// explicit override if set, otherwise the default for its priority tier.
// An empty tier means the default ("high", 100%). Unknown tiers also fall back
// to 100%, which can only happen when coordination is disabled because
// Validate rejects them otherwise.
func (c CoordinationConfig) CapacityCeilingPercent() float64 {
	if c.PriorityCeilingPercent > 0 {
		return c.PriorityCeilingPercent
	}
	if ceiling, ok := priorityCeilingPercents[c.Priority]; ok {
		return ceiling
	}
	return 100
}

// DynamoDBCoordinationConfig configures DynamoDB-based distributed coordination.
//
// DynamoDB provides atomic capacity claims via conditional writes and automatic claim
// expiration via TTL. This is the recommended coordination backend for AWS environments.
type DynamoDBCoordinationConfig struct {
	// TableName is the DynamoDB table name for storing capacity claims.
	// REQUIRED when coordination backend is "dynamodb".
	//
	// Example: "veneer-capacity-coordination"
	TableName string `yaml:"tableName,omitempty"`

	// Region is the AWS region where the DynamoDB table exists.
	// REQUIRED when coordination backend is "dynamodb".
	//
	// Example: "us-west-2"
	Region string `yaml:"region,omitempty"`

	// RoleArn is the IAM role ARN to assume for cross-account DynamoDB access.
	// Optional: if empty, uses the cluster's default AWS credentials.
	//
	// Use this when the DynamoDB table is in a different AWS account than the cluster.
	//
	// Example: "arn:aws:iam::123456789012:role/VeneerCoordinationRole"
	RoleArn string `yaml:"roleArn,omitempty"`

	// ClaimTTL is how long capacity claims remain valid before expiring.
	// Claims are automatically deleted by DynamoDB TTL after expiration.
	//
	// Default: 10m (10 minutes)
	// Must be greater than RenewalInterval to allow for renewal before expiration.
	ClaimTTL time.Duration `yaml:"claimTTL,omitempty"`

	// RenewalInterval is how often active claims are renewed (ExpiresAt updated).
	// MUST be less than ClaimTTL to prevent claim expiration.
	//
	// Default: 5m (5 minutes) - matches reconciliation interval
	RenewalInterval time.Duration `yaml:"renewalInterval,omitempty"`

	// DemandTTL is how long a capacity denial keeps lower-priority clusters from
	// borrowing. A denied cluster refreshes its demand on every reconcile, so this
	// must exceed the reconcile interval (5m).
	// Default: 10m
	DemandTTL time.Duration `yaml:"demandTTL,omitempty"`
}

// Load loads configuration from a YAML file and validates it.
//
// Configuration precedence (highest to lowest):
//  1. Environment variables (VENEER_* prefix)
//  2. Configuration file values
//  3. Default values
func Load(path string) (*Config, error) {
	v := viper.New()

	// Set configuration file
	v.SetConfigFile(path)

	// Set default values
	v.SetDefault(KeyPrometheusURL, DefaultPrometheusURL)
	v.SetDefault(KeyLogLevel, DefaultLogLevel)
	v.SetDefault(KeyMetricsBindAddress, DefaultMetricsBindAddress)
	v.SetDefault(KeyHealthProbeBindAddress, DefaultHealthProbeBindAddress)
	v.SetDefault(KeyOverlayUtilizationThreshold, DefaultOverlayUtilizationThreshold)
	v.SetDefault(KeyOverlayReservedInstanceEnabled, DefaultOverlayReservedInstanceEnabled)
	v.SetDefault(KeyOverlayReservedInstancePriceAdjustment, DefaultOverlayReservedInstancePriceAdjustment)
	v.SetDefault(KeyOverlayEC2InstanceSavingsPlanEnabled, DefaultOverlayEC2InstanceSavingsPlanEnabled)
	v.SetDefault(KeyOverlayEC2InstanceSavingsPlanPriceAdjustment, DefaultOverlayEC2InstanceSavingsPlanPriceAdjustment)
	v.SetDefault(KeyOverlayComputeSavingsPlanEnabled, DefaultOverlayComputeSavingsPlanEnabled)
	v.SetDefault(KeyOverlayComputeSavingsPlanPriceAdjustment, DefaultOverlayComputeSavingsPlanPriceAdjustment)
	v.SetDefault(KeyOverlayComputeSPMinRemainingCapacityDollars, DefaultOverlayComputeSPMinRemainingCapacityDollars)
	v.SetDefault(KeyOverlayComputeSPMinBelowThresholdDuration, DefaultOverlayComputeSPMinBelowThresholdDuration)
	v.SetDefault(KeyOverlayWeightReservedInstance, DefaultOverlayWeightReservedInstance)
	v.SetDefault(KeyOverlayWeightEC2InstanceSavingsPlan, DefaultOverlayWeightEC2InstanceSavingsPlan)
	v.SetDefault(KeyOverlayWeightComputeSavingsPlan, DefaultOverlayWeightComputeSavingsPlan)
	v.SetDefault(KeyOverlayNamingReservedInstancePrefix, DefaultOverlayNamingReservedInstancePrefix)
	v.SetDefault(KeyOverlayNamingEC2InstanceSPPrefix, DefaultOverlayNamingEC2InstanceSPPrefix)
	v.SetDefault(KeyOverlayNamingComputeSPPrefix, DefaultOverlayNamingComputeSPPrefix)
	v.SetDefault(KeyPreferencesEnabled, DefaultPreferencesEnabled)
	v.SetDefault(KeyCoordinationPriority, DefaultCoordinationPriority)
	v.SetDefault(KeyCoordinationBorrowIdleCapacity, DefaultCoordinationBorrowIdleCapacity)
	v.SetDefault(KeyCoordinationDynamoDBClaimTTL, DefaultCoordinationDynamoDBClaimTTL)
	v.SetDefault(KeyCoordinationDynamoDBDemandTTL, DefaultCoordinationDynamoDBDemandTTL)
	v.SetDefault(KeyCoordinationDynamoDBRenewalInterval, DefaultCoordinationDynamoDBRenewalInterval)

	// Enable environment variable overrides with VENEER_ prefix
	v.SetEnvPrefix(EnvPrefix)
	_ = v.BindEnv(KeyPrometheusURL, EnvPrometheusURL)
	_ = v.BindEnv(KeyLogLevel, EnvLogLevel)
	_ = v.BindEnv(KeyMetricsBindAddress, EnvMetricsBindAddress)
	_ = v.BindEnv(KeyHealthProbeBindAddress, EnvHealthProbeBindAddress)
	_ = v.BindEnv(KeyAWSAccountID, EnvAWSAccountID)
	_ = v.BindEnv(KeyAWSRegion, EnvAWSRegion)
	_ = v.BindEnv(KeyOverlayDisabled, EnvOverlayDisabled)
	_ = v.BindEnv(KeyOverlayReservedInstanceEnabled, EnvOverlayReservedInstanceEnabled)
	_ = v.BindEnv(KeyOverlayReservedInstancePriceAdjustment, EnvOverlayReservedInstancePriceAdjustment)
	_ = v.BindEnv(KeyOverlayEC2InstanceSavingsPlanEnabled, EnvOverlayEC2InstanceSavingsPlanEnabled)
	_ = v.BindEnv(KeyOverlayEC2InstanceSavingsPlanPriceAdjustment, EnvOverlayEC2InstanceSavingsPlanPriceAdjustment)
	_ = v.BindEnv(KeyOverlayComputeSavingsPlanEnabled, EnvOverlayComputeSavingsPlanEnabled)
	_ = v.BindEnv(KeyOverlayComputeSavingsPlanPriceAdjustment, EnvOverlayComputeSavingsPlanPriceAdjustment)
	_ = v.BindEnv(KeyOverlayComputeSPMinRemainingCapacityDollars, EnvOverlayComputeSPMinRemainingCapacityDollars)
	_ = v.BindEnv(KeyOverlayComputeSPMinBelowThresholdDuration, EnvOverlayComputeSPMinBelowThresholdDuration)
	_ = v.BindEnv(KeyCoordinationBackend, EnvCoordinationBackend)
	_ = v.BindEnv(KeyCoordinationClusterID, EnvCoordinationClusterID)
	_ = v.BindEnv(KeyCoordinationPriority, EnvCoordinationPriority)
	_ = v.BindEnv(KeyCoordinationPriorityCeilingPercent, EnvCoordinationPriorityCeilingPercent)
	_ = v.BindEnv(KeyCoordinationBorrowIdleCapacity, EnvCoordinationBorrowIdleCapacity)
	_ = v.BindEnv(KeyCoordinationDynamoDBDemandTTL, EnvCoordinationDynamoDBDemandTTL)
	_ = v.BindEnv(KeyCoordinationDynamoDBTableName, EnvCoordinationDynamoDBTableName)
	_ = v.BindEnv(KeyCoordinationDynamoDBRegion, EnvCoordinationDynamoDBRegion)
	_ = v.BindEnv(KeyCoordinationDynamoDBRoleArn, EnvCoordinationDynamoDBRoleArn)
	_ = v.BindEnv(KeyCoordinationDynamoDBClaimTTL, EnvCoordinationDynamoDBClaimTTL)
	_ = v.BindEnv(KeyCoordinationDynamoDBRenewalInterval, EnvCoordinationDynamoDBRenewalInterval)

	// Read configuration file
	if err := v.ReadInConfig(); err != nil {
		return nil, fmt.Errorf("failed to read config file %s: %w", path, err)
	}

	if err := validateDurationSetting(v); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}

	// Unmarshal into Config struct
	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("failed to parse config file %s: %w", path, err)
	}

	// Validate configuration
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}

	return &cfg, nil
}

// Validate checks that the configuration is valid and returns an error if not.
func (c *Config) Validate() error {
	// Validate Prometheus URL
	if c.PrometheusURL == "" {
		return fmt.Errorf("prometheus URL is required")
	}

	// Validate AWS configuration (required)
	if c.AWS.AccountID == "" {
		return fmt.Errorf("aws.accountId is required - set via config file or VENEER_AWS_ACCOUNT_ID env var")
	}
	if c.AWS.Region == "" {
		return fmt.Errorf("aws.region is required - set via config file or VENEER_AWS_REGION env var")
	}

	// Validate AWS account ID format (12 digits)
	if len(c.AWS.AccountID) != 12 {
		return fmt.Errorf("aws.accountId must be exactly 12 digits, got %q", c.AWS.AccountID)
	}
	for _, ch := range c.AWS.AccountID {
		if ch < '0' || ch > '9' {
			return fmt.Errorf("aws.accountId must contain only digits, got %q", c.AWS.AccountID)
		}
	}

	// Validate log level
	validLogLevels := map[string]bool{
		"debug": true,
		"info":  true,
		"warn":  true,
		"error": true,
	}
	if c.LogLevel != "" && !validLogLevels[c.LogLevel] {
		return fmt.Errorf("invalid log level %q, must be one of: debug, info, warn, error", c.LogLevel)
	}

	// Validate overlay configuration
	if c.Overlays.UtilizationThreshold < 0 || c.Overlays.UtilizationThreshold > 100 {
		return fmt.Errorf(
			"overlay utilization threshold must be between 0 and 100, got %f",
			c.Overlays.UtilizationThreshold,
		)
	}

	if err := validatePriceAdjustment(
		"overlays.reservedInstance.priceAdjustment",
		c.Overlays.ReservedInstance.PriceAdjustment,
	); err != nil {
		return err
	}
	if err := validatePriceAdjustment(
		"overlays.ec2InstanceSavingsPlan.priceAdjustment",
		c.Overlays.EC2InstanceSavingsPlan.PriceAdjustment,
	); err != nil {
		return err
	}
	if err := validatePriceAdjustment(
		"overlays.computeSavingsPlan.priceAdjustment",
		c.Overlays.ComputeSavingsPlan.PriceAdjustment,
	); err != nil {
		return err
	}
	if math.IsNaN(c.Overlays.ComputeSavingsPlan.MinRemainingCapacityDollars) ||
		math.IsInf(c.Overlays.ComputeSavingsPlan.MinRemainingCapacityDollars, 0) ||
		c.Overlays.ComputeSavingsPlan.MinRemainingCapacityDollars < 0 {
		return fmt.Errorf(
			"overlays.computeSavingsPlan.minRemainingCapacityDollars must be a finite non-negative number, got %f",
			c.Overlays.ComputeSavingsPlan.MinRemainingCapacityDollars,
		)
	}
	if c.Overlays.ComputeSavingsPlan.MinBelowThresholdDuration < 0 {
		return fmt.Errorf(
			"overlays.computeSavingsPlan.minBelowThresholdDuration must be non-negative, got %s",
			c.Overlays.ComputeSavingsPlan.MinBelowThresholdDuration,
		)
	}
	seenNodePools := make(map[string]struct{}, len(c.Overlays.ComputeSavingsPlan.NodePoolSelector.Names))
	for _, name := range c.Overlays.ComputeSavingsPlan.NodePoolSelector.Names {
		if errors := validation.IsDNS1123Label(name); len(errors) > 0 {
			return fmt.Errorf(
				"overlays.computeSavingsPlan.nodePoolSelector.names contains invalid NodePool name %q: %s",
				name,
				errors[0],
			)
		}
		if _, exists := seenNodePools[name]; exists {
			return fmt.Errorf("overlays.computeSavingsPlan.nodePoolSelector.names contains duplicate NodePool name %q", name)
		}
		seenNodePools[name] = struct{}{}
	}

	// Validate weights are positive
	if c.Overlays.Weights.ReservedInstance < 0 {
		return fmt.Errorf(
			"reserved instance weight must be non-negative, got %d",
			c.Overlays.Weights.ReservedInstance,
		)
	}
	if c.Overlays.Weights.EC2InstanceSavingsPlan < 0 {
		return fmt.Errorf(
			"ec2 instance savings plan weight must be non-negative, got %d",
			c.Overlays.Weights.EC2InstanceSavingsPlan,
		)
	}
	if c.Overlays.Weights.ComputeSavingsPlan < 0 {
		return fmt.Errorf(
			"compute savings plan weight must be non-negative, got %d",
			c.Overlays.Weights.ComputeSavingsPlan,
		)
	}

	// Validate coordination configuration
	if c.Coordination.Backend != "" {
		// ClusterID is required when coordination is enabled
		if c.Coordination.ClusterID == "" {
			return fmt.Errorf(
				"coordination.clusterId is required when coordination.backend is set",
			)
		}

		// Validate cluster ID format (must be valid DNS-1123 label)
		if errors := validation.IsDNS1123Label(c.Coordination.ClusterID); len(errors) > 0 {
			return fmt.Errorf(
				"coordination.clusterId must be a valid DNS-1123 label (lowercase alphanumeric plus hyphens), got %q: %s",
				c.Coordination.ClusterID,
				errors[0],
			)
		}

		// Empty means the default tier ("high"); Load fills it in, but configs
		// built in code may leave it unset.
		if _, ok := priorityCeilingPercents[c.Coordination.Priority]; !ok && c.Coordination.Priority != "" {
			return fmt.Errorf(
				"coordination.priority must be one of %q, %q or %q, got %q",
				PriorityHigh, PriorityMedium, PriorityLow, c.Coordination.Priority,
			)
		}
		if ceiling := c.Coordination.PriorityCeilingPercent; ceiling < 0 || ceiling > 100 {
			return fmt.Errorf(
				"coordination.priorityCeilingPercent must be between 0 (tier default) and 100, got %v",
				ceiling,
			)
		}

		// DynamoDB-specific validation
		if c.Coordination.Backend == "dynamodb" {
			if c.Coordination.DynamoDB.TableName == "" {
				return fmt.Errorf(
					"coordination.dynamodb.tableName is required when coordination.backend is 'dynamodb'",
				)
			}
			if c.Coordination.DynamoDB.Region == "" {
				return fmt.Errorf(
					"coordination.dynamodb.region is required when coordination.backend is 'dynamodb'",
				)
			}
			if c.Coordination.DynamoDB.ClaimTTL < time.Minute {
				return fmt.Errorf(
					"coordination.dynamodb.claimTTL must be at least 1 minute, got %s",
					c.Coordination.DynamoDB.ClaimTTL,
				)
			}
			if c.Coordination.DynamoDB.RenewalInterval >= c.Coordination.DynamoDB.ClaimTTL {
				return fmt.Errorf(
					"coordination.dynamodb.renewalInterval (%s) must be less than claimTTL (%s) to prevent claim expiration",
					c.Coordination.DynamoDB.RenewalInterval,
					c.Coordination.DynamoDB.ClaimTTL,
				)
			}
			// Zero means "use the default" for configs built in code.
			if ttl := c.Coordination.DynamoDB.DemandTTL; ttl != 0 && ttl < time.Minute {
				return fmt.Errorf(
					"coordination.dynamodb.demandTTL must be at least 1 minute, got %s", ttl,
				)
			}
			if c.Coordination.DynamoDB.RenewalInterval < time.Minute {
				return fmt.Errorf(
					"coordination.dynamodb.renewalInterval must be at least 1 minute, got %s",
					c.Coordination.DynamoDB.RenewalInterval,
				)
			}
		} else {
			return fmt.Errorf(
				"coordination.backend must be 'dynamodb' or empty (got %q)",
				c.Coordination.Backend,
			)
		}
	}

	return nil
}

// PriceAdjustmentPattern is the accepted syntax for cost-aware overlay discounts.
// It is exported so configuration and generated-resource validation cannot drift.
var PriceAdjustmentPattern = regexp.MustCompile(`^-(([1-9][0-9]?)(\.[0-9]+)?|0\.[0-9]*[1-9][0-9]*)%$`)

func validatePriceAdjustment(key, adjustment string) error {
	if !PriceAdjustmentPattern.MatchString(adjustment) {
		return fmt.Errorf("%s must be a percentage discount strictly between -100%% and 0%%, got %q", key, adjustment)
	}
	return nil
}

func validateDurationSetting(v *viper.Viper) error {
	const key = KeyOverlayComputeSPMinBelowThresholdDuration
	if raw, ok := os.LookupEnv(EnvOverlayComputeSPMinBelowThresholdDuration); ok {
		if _, err := time.ParseDuration(raw); err != nil {
			return fmt.Errorf("%s must include a duration unit such as 15m, got %q", key, raw)
		}
		return nil
	}
	if !v.InConfig(key) {
		return nil
	}
	raw := v.Get(key)
	value, ok := raw.(string)
	if !ok {
		return fmt.Errorf("%s must include a duration unit such as 15m, got %v", key, raw)
	}
	if _, err := time.ParseDuration(value); err != nil {
		return fmt.Errorf("%s must include a duration unit such as 15m, got %q", key, value)
	}
	return nil
}
