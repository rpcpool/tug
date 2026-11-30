package store

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/hashicorp/nomad/api"
)

// NomadVarsAPI abstracts Nomad's Variables client methods for testability.
type NomadVarsAPI interface {
	Read(path string, q *api.QueryOptions) (*api.Variable, *api.QueryMeta, error)
	Update(sv *api.Variable, q *api.WriteOptions) (*api.Variable, *api.WriteMeta, error)
	Delete(path string, q *api.WriteOptions) (*api.WriteMeta, error)
	PrefixList(prefix string, q *api.QueryOptions) ([]*api.VariableMetadata, *api.QueryMeta, error)
}

// NomadVarStore stores only a compact digest/pointer and resource inventory
// index per Application in a Nomad Variable (at `<prefix>/<namespace>/<app>`).
// By storing only compact metadata pointers rather than full manifests, it
// protects Nomad's Raft log when Consul is not available.
type NomadVarStore struct {
	vars      NomadVarsAPI
	namespace string
	prefix    string
}

// NewNomadVarStore creates a compact Nomad Variable backed StatusStore.
func NewNomadVarStore(client *api.Client, storeNamespace, prefix string) *NomadVarStore {
	var vars NomadVarsAPI
	if client != nil {
		vars = client.Variables()
	}
	return NewNomadVarStoreWithAPI(vars, storeNamespace, prefix)
}

// NewNomadVarStoreWithAPI creates a NomadVarStore with a custom NomadVarsAPI implementation.
func NewNomadVarStoreWithAPI(vars NomadVarsAPI, storeNamespace, prefix string) *NomadVarStore {
	if storeNamespace == "" {
		storeNamespace = "default"
	}
	prefix = strings.Trim(prefix, "/")
	if prefix == "" {
		prefix = "tug/status"
	}
	return &NomadVarStore{
		vars:      vars,
		namespace: storeNamespace,
		prefix:    prefix,
	}
}

func (n *NomadVarStore) varPath(appNamespace, appName string) string {
	if appNamespace == "" {
		appNamespace = "default"
	}
	return fmt.Sprintf("%s/%s/%s", n.prefix, appNamespace, appName)
}

// GetStatus reads the compact ApplicationStatus pointer from a Nomad Variable.
func (n *NomadVarStore) GetStatus(_ context.Context, namespace, appName string) (*ApplicationStatus, error) {
	if n.vars == nil {
		return nil, nil
	}
	path := n.varPath(namespace, appName)
	nv, _, err := n.vars.Read(path, &api.QueryOptions{Namespace: n.namespace})
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "not found") || strings.Contains(err.Error(), "404") {
			return nil, nil
		}
		return nil, fmt.Errorf("nomad variable read %s: %w", path, err)
	}
	if nv == nil || nv.Items == nil {
		return nil, nil
	}
	return decodeNomadVarItems(nv.Items)
}

// PutStatus writes a compact ApplicationStatus pointer to a Nomad Variable,
// skipping the Raft write if the digest, sync/health status, and revision are unchanged.
func (n *NomadVarStore) PutStatus(_ context.Context, status ApplicationStatus) error {
	if n.vars == nil {
		return nil
	}
	if status.Namespace == "" {
		status.Namespace = "default"
	}
	if status.InventoryDigest == "" && len(status.ManagedResources) > 0 {
		status.InventoryDigest = ComputeInventoryDigest(status.ManagedResources)
	}
	path := n.varPath(status.Namespace, status.Application)
	status.ManagedResources = append([]ResourceRef(nil), status.ManagedResources...)
	for i := range status.ManagedResources {
		status.ManagedResources[i].Message = ""
	}

	// Read existing variable first to avoid redundant Raft writes if nothing changed.
	existing, _, _ := n.vars.Read(path, &api.QueryOptions{Namespace: n.namespace})
	if existing != nil && existing.Items != nil {
		prev, err := decodeNomadVarItems(existing.Items)
		if err == nil && prev != nil {
			prev.UpdatedAt = status.UpdatedAt
			if reflect.DeepEqual(*prev, status) {
				return nil
			}
		}
	}

	data, err := status.MarshalCompact()
	if err != nil {
		return fmt.Errorf("marshal status: %w", err)
	}
	nv := &api.Variable{Namespace: n.namespace, Path: path, Items: api.VariableItems{"status": string(data)}}
	if existing != nil {
		nv.ModifyIndex = existing.ModifyIndex
	}

	_, _, err = n.vars.Update(nv, &api.WriteOptions{Namespace: n.namespace})
	if err != nil {
		return fmt.Errorf("nomad variable update %s: %w", path, err)
	}
	return nil
}

// ListStatuses lists all compact ApplicationStatus records under the configured Nomad Variable prefix.
func (n *NomadVarStore) ListStatuses(_ context.Context) ([]ApplicationStatus, error) {
	if n.vars == nil {
		return nil, nil
	}
	metas, _, err := n.vars.PrefixList(n.prefix+"/", &api.QueryOptions{Namespace: n.namespace})
	if err != nil {
		return nil, fmt.Errorf("nomad variable prefix list %s: %w", n.prefix, err)
	}

	out := make([]ApplicationStatus, 0, len(metas))
	for _, meta := range metas {
		if meta == nil {
			continue
		}
		nv, _, err := n.vars.Read(meta.Path, &api.QueryOptions{Namespace: n.namespace})
		if err != nil {
			if strings.Contains(strings.ToLower(err.Error()), "not found") || strings.Contains(err.Error(), "404") {
				continue
			}
			return nil, fmt.Errorf("nomad variable read %s: %w", meta.Path, err)
		}
		if nv == nil || nv.Items == nil {
			continue
		}
		st, err := decodeNomadVarItems(nv.Items)
		if err != nil {
			return nil, fmt.Errorf("decode status %s: %w", meta.Path, err)
		}
		out = append(out, *st)
	}

	sort.Slice(out, func(i, j int) bool {
		return appKey(out[i].Namespace, out[i].Application) < appKey(out[j].Namespace, out[j].Application)
	})
	return out, nil
}

// DeleteStatus deletes the Nomad Variable storing the ApplicationStatus pointer.
func (n *NomadVarStore) DeleteStatus(_ context.Context, namespace, appName string) error {
	if n.vars == nil {
		return nil
	}
	path := n.varPath(namespace, appName)
	_, err := n.vars.Delete(path, &api.WriteOptions{Namespace: n.namespace})
	if err != nil && !strings.Contains(strings.ToLower(err.Error()), "not found") {
		return fmt.Errorf("nomad variable delete %s: %w", path, err)
	}
	return nil
}

func decodeNomadVarItems(items api.VariableItems) (*ApplicationStatus, error) {
	if value := items["status"]; value != "" {
		var status ApplicationStatus
		if err := json.Unmarshal([]byte(value), &status); err != nil {
			return nil, fmt.Errorf("unmarshal status: %w", err)
		}
		return &status, nil
	}
	st := &ApplicationStatus{
		Application:        items["app"],
		Namespace:          items["ns"],
		SyncStatus:         SyncStatusCode(items["sync"]),
		HealthStatus:       HealthStatusCode(items["health"]),
		LastSyncedRevision: items["rev"],
		TargetRevision:     items["target_rev"],
		InventoryDigest:    items["digest"],
		Message:            items["msg"],
	}
	if tsStr := items["ts"]; tsStr != "" {
		if t, err := time.Parse(time.RFC3339, tsStr); err == nil {
			st.UpdatedAt = t
		}
	}
	if invStr := items["inv"]; invStr != "" {
		var inv []ResourceRef
		if err := json.Unmarshal([]byte(invStr), &inv); err != nil {
			return nil, fmt.Errorf("unmarshal compact inventory: %w", err)
		}
		st.ManagedResources = inv
	}
	return st, nil
}
