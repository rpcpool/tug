// Package store defines the pluggable state and status backend for tug.
// Because Nomad Variables are replicated via Raft and intended for small secrets
// or configurations, tug stores lightweight sync status and resource inventory
// pointers in a pluggable StatusStore (Consul KV, compact Nomad Variable, or in-memory).
package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"time"
)

// SyncStatusCode indicates whether an Application matches its desired Git state.
type SyncStatusCode string

const (
	SyncStatusUnknown   SyncStatusCode = "Unknown"
	SyncStatusSynced    SyncStatusCode = "Synced"
	SyncStatusOutOfSync SyncStatusCode = "OutOfSync"
)

// HealthStatusCode indicates the runtime health of an Application's Nomad resources.
type HealthStatusCode string

const (
	HealthStatusUnknown     HealthStatusCode = "Unknown"
	HealthStatusHealthy     HealthStatusCode = "Healthy"
	HealthStatusProgressing HealthStatusCode = "Progressing"
	HealthStatusDegraded    HealthStatusCode = "Degraded"
	HealthStatusMissing     HealthStatusCode = "Missing"
)

// ResourceKind identifies the type of Nomad resource managed by tug.
type ResourceKind string

const (
	ResourceKindJob       ResourceKind = "Job"
	ResourceKindNamespace ResourceKind = "Namespace"
	ResourceKindQuota     ResourceKind = "Quota"
	ResourceKindVolume    ResourceKind = "Volume"
	ResourceKindVariable  ResourceKind = "Variable"
)

// ResourceRef records a single Nomad resource in an Application's managed inventory.
// This lightweight record enables deterministic drift checks and safe pruning.
type ResourceRef struct {
	Kind        ResourceKind     `json:"kind"`
	Namespace   string           `json:"namespace,omitempty"`
	NodePool    string           `json:"node_pool,omitempty"`
	Name        string           `json:"name"`
	Hash        string           `json:"hash"`
	Sync        SyncStatusCode   `json:"sync,omitempty"`
	Health      HealthStatusCode `json:"health,omitempty"`
	Message     string           `json:"message,omitempty"`
	CreateIndex uint64           `json:"create_index,omitempty"`
}

// Key returns a unique canonical string for a ResourceRef.
func (r ResourceRef) Key() string {
	ns := r.Namespace
	if ns == "" {
		ns = "default"
	}
	return fmt.Sprintf("%s/%s/%s", r.Kind, ns, r.Name)
}

// ApplicationStatus holds the compact reconciliation state of an Application.
type ApplicationStatus struct {
	PendingSync          *SyncOperation       `json:"pending_sync,omitempty"`
	SyncHistory          []SyncOperation      `json:"sync_history,omitempty"`
	VersionHistory       []ApplicationVersion `json:"version_history,omitempty"`
	RevisionOverride     *RevisionOverride    `json:"revision_override,omitempty"`
	Application          string               `json:"application"`
	Project              string               `json:"project,omitempty"`
	ApplicationSet       string               `json:"application_set,omitempty"`
	RegionalDeployment   string               `json:"regional_deployment"`
	DestinationNamespace string               `json:"destination_namespace,omitempty"`
	DestinationRegion    string               `json:"destination_region,omitempty"`
	Orphaned             bool                 `json:"orphaned,omitempty"`
	Retained             bool                 `json:"retained,omitempty"`
	RolloutRevision      string               `json:"rollout_revision,omitempty"`
	RolloutFingerprint   string               `json:"rollout_fingerprint,omitempty"`
	RolloutStarted       bool                 `json:"rollout_started,omitempty"`
	RolloutControl       *RolloutControl      `json:"rollout_control,omitempty"`
	HookRun              string               `json:"hook_run,omitempty"`
	Hooks                []HookStatus         `json:"hooks,omitempty"`
	OrphanedResources    []ResourceRef        `json:"orphaned_resources,omitempty"`
	Namespace            string               `json:"namespace"`
	SyncStatus           SyncStatusCode       `json:"sync_status"`
	HealthStatus         HealthStatusCode     `json:"health_status"`
	LastSyncedRevision   string               `json:"last_synced_revision,omitempty"`
	TargetRevision       string               `json:"target_revision,omitempty"`
	InventoryDigest      string               `json:"inventory_digest,omitempty"`
	ManagedResources     []ResourceRef        `json:"managed_resources,omitempty"`
	Message              string               `json:"message,omitempty"`
	UpdatedAt            time.Time            `json:"updated_at"`
}

// UnmarshalJSON upgrades statuses from before ApplicationSets had generators.
// Older writers used application_set for regional targets. New writers include
// regional_deployment, even when empty, to distinguish generated status records.
func (s *ApplicationStatus) UnmarshalJSON(data []byte) error {
	type statusFields ApplicationStatus
	var wire struct {
		statusFields
		RegionalDeployment *string `json:"regional_deployment"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	*s = ApplicationStatus(wire.statusFields)
	if wire.RegionalDeployment == nil {
		s.RegionalDeployment = s.ApplicationSet
		s.ApplicationSet = ""
	} else {
		s.RegionalDeployment = *wire.RegionalDeployment
	}
	return nil
}

// ComputeInventoryDigest returns a deterministic SHA-256 hex digest of ManagedResources.
func ComputeInventoryDigest(resources []ResourceRef) string {
	sorted := make([]ResourceRef, len(resources))
	copy(sorted, resources)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].Key() < sorted[j].Key()
	})
	h := sha256.New()
	for _, r := range sorted {
		_, _ = fmt.Fprintf(h, "%s:%s\n", r.Key(), r.Hash)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// MarshalCompact serializes ApplicationStatus to compact JSON.
func (s ApplicationStatus) MarshalCompact() ([]byte, error) {
	return json.Marshal(s)
}

// StatusStore persists and retrieves ApplicationStatus records.
type StatusStore interface {
	GetStatus(ctx context.Context, namespace, appName string) (*ApplicationStatus, error)
	PutStatus(ctx context.Context, status ApplicationStatus) error
	ListStatuses(ctx context.Context) ([]ApplicationStatus, error)
	DeleteStatus(ctx context.Context, namespace, appName string) error
}
