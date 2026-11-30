package store_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/store"
)

func sampleStatus(app string) store.ApplicationStatus {
	return store.ApplicationStatus{
		Application:        app,
		Namespace:          "default",
		SyncStatus:         store.SyncStatusSynced,
		HealthStatus:       store.HealthStatusHealthy,
		LastSyncedRevision: "abc1234",
		TargetRevision:     "main",
		ManagedResources: []store.ResourceRef{
			{
				Kind:      store.ResourceKindJob,
				Namespace: "default",
				Name:      "web",
				Hash:      "111222333",
				Sync:      store.SyncStatusSynced,
				Health:    store.HealthStatusHealthy,
			},
		},
		UpdatedAt: time.Now().UTC().Truncate(time.Second),
	}
}

func TestMemoryStoreCRUD(t *testing.T) {
	ctx := context.Background()
	mem := store.NewMemoryStore()

	st := sampleStatus("payments")
	if err := mem.PutStatus(ctx, st); err != nil {
		t.Fatalf("PutStatus: %v", err)
	}

	got, err := mem.GetStatus(ctx, "default", "payments")
	if err != nil || got == nil {
		t.Fatalf("GetStatus: err=%v, got=%v", err, got)
	}
	if got.InventoryDigest == "" {
		t.Fatal("expected non-empty InventoryDigest")
	}
	if got.LastSyncedRevision != "abc1234" {
		t.Fatalf("unexpected revision: %s", got.LastSyncedRevision)
	}

	list, err := mem.ListStatuses(ctx)
	if err != nil || len(list) != 1 {
		t.Fatalf("ListStatuses: err=%v, len=%d", err, len(list))
	}

	if err := mem.DeleteStatus(ctx, "default", "payments"); err != nil {
		t.Fatalf("DeleteStatus: %v", err)
	}
	after, err := mem.GetStatus(ctx, "default", "payments")
	if err != nil || after != nil {
		t.Fatalf("expected nil after delete, got %v (err=%v)", after, err)
	}
}

func TestConsulStoreCRUD(t *testing.T) {
	var mu sync.Mutex
	kv := make(map[string][]byte)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		key := strings.TrimPrefix(r.URL.Path, "/v1/kv/")
		switch r.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			kv[key] = body
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("true"))
		case http.MethodGet:
			if r.URL.Query().Get("recurse") == "true" {
				var pairs []map[string]string
				for k, v := range kv {
					if strings.HasPrefix(k, key) {
						pairs = append(pairs, map[string]string{
							"Key":   k,
							"Value": base64.StdEncoding.EncodeToString(v),
						})
					}
				}
				if len(pairs) == 0 {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				_ = json.NewEncoder(w).Encode(pairs)
				return
			}
			val, ok := kv[key]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(val)
		case http.MethodDelete:
			delete(kv, key)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("true"))
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	cs := store.NewConsulStore(store.ConsulConfig{
		Address: srv.URL,
		Prefix:  "tug/status",
	})

	st := sampleStatus("checkout")
	if err := cs.PutStatus(ctx, st); err != nil {
		t.Fatalf("ConsulStore.PutStatus: %v", err)
	}

	got, err := cs.GetStatus(ctx, "default", "checkout")
	if err != nil || got == nil {
		t.Fatalf("ConsulStore.GetStatus: err=%v, got=%v", err, got)
	}
	if got.Application != "checkout" || got.SyncStatus != store.SyncStatusSynced {
		t.Fatalf("unexpected status from Consul: %+v", got)
	}

	list, err := cs.ListStatuses(ctx)
	if err != nil || len(list) != 1 {
		t.Fatalf("ConsulStore.ListStatuses: err=%v, len=%d", err, len(list))
	}

	if err := cs.DeleteStatus(ctx, "default", "checkout"); err != nil {
		t.Fatalf("ConsulStore.DeleteStatus: %v", err)
	}
	deleted, err := cs.GetStatus(ctx, "default", "checkout")
	if err != nil || deleted != nil {
		t.Fatalf("expected nil after Consul delete, got %v (err=%v)", deleted, err)
	}
}

type fakeNomadVars struct {
	mu      sync.Mutex
	vars    map[string]*api.Variable
	updates int
}

func (f *fakeNomadVars) Read(path string, _ *api.QueryOptions) (*api.Variable, *api.QueryMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.vars[path]
	if !ok {
		return nil, nil, nil
	}
	return v, &api.QueryMeta{}, nil
}

func (f *fakeNomadVars) Update(sv *api.Variable, _ *api.WriteOptions) (*api.Variable, *api.WriteMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.vars == nil {
		f.vars = make(map[string]*api.Variable)
	}
	f.updates++
	copied := *sv
	copied.ModifyIndex = uint64(f.updates)
	f.vars[sv.Path] = &copied
	return &copied, &api.WriteMeta{}, nil
}

func (f *fakeNomadVars) CheckedUpdate(sv *api.Variable, _ *api.WriteOptions) (*api.Variable, *api.WriteMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.vars == nil {
		f.vars = make(map[string]*api.Variable)
	}
	if existing := f.vars[sv.Path]; existing != nil {
		return nil, nil, api.ErrCASConflict{CheckIndex: sv.ModifyIndex, Conflict: existing}
	}
	f.updates++
	copied := *sv
	copied.ModifyIndex = uint64(f.updates)
	f.vars[sv.Path] = &copied
	return &copied, &api.WriteMeta{}, nil
}

func (f *fakeNomadVars) Delete(path string, _ *api.WriteOptions) (*api.WriteMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.vars, path)
	return &api.WriteMeta{}, nil
}

func (f *fakeNomadVars) PrefixList(prefix string, _ *api.QueryOptions) ([]*api.VariableMetadata, *api.QueryMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*api.VariableMetadata
	for k, v := range f.vars {
		if strings.HasPrefix(k, prefix) {
			out = append(out, &api.VariableMetadata{
				Namespace: v.Namespace,
				Path:      v.Path,
			})
		}
	}
	return out, &api.QueryMeta{}, nil
}

func TestNomadVarStoreCompactAndDeduplicatedWrites(t *testing.T) {
	ctx := context.Background()
	fakeVars := &fakeNomadVars{}
	nvs := store.NewNomadVarStoreWithAPI(fakeVars, "default", "tug/status")

	st := sampleStatus("frontend")
	if err := nvs.PutStatus(ctx, st); err != nil {
		t.Fatalf("NomadVarStore.PutStatus: %v", err)
	}
	if fakeVars.updates != 1 {
		t.Fatalf("expected 1 update, got %d", fakeVars.updates)
	}

	// Writing identical status again should skip the Raft write!
	if err := nvs.PutStatus(ctx, st); err != nil {
		t.Fatalf("NomadVarStore.PutStatus second call: %v", err)
	}
	if fakeVars.updates != 1 {
		t.Fatalf("expected redundant Nomad Variable write to be skipped, updates=%d", fakeVars.updates)
	}

	got, err := nvs.GetStatus(ctx, "default", "frontend")
	if err != nil || got == nil {
		t.Fatalf("NomadVarStore.GetStatus: err=%v, got=%v", err, got)
	}
	if len(got.ManagedResources) != 1 || got.ManagedResources[0].Name != "web" {
		t.Fatalf("unexpected inventory from NomadVarStore: %+v", got.ManagedResources)
	}
}

func TestNomadStatusRetainsDeploymentState(t *testing.T) {
	ctx := context.Background()
	vars := &fakeNomadVars{vars: map[string]*api.Variable{
		"tug/status/default/frontend": {Items: api.VariableItems{
			"app": "frontend", "ns": "default", "rev": "abc123", "sync": "Synced",
			"inv": `[{"kind":"Job","namespace":"default","name":"web","hash":"abc"}]`,
		}},
	}}
	backend := store.NewNomadVarStoreWithAPI(vars, "default", "tug/status")
	st, err := backend.GetStatus(ctx, "default", "frontend")
	if err != nil || st == nil || st.LastSyncedRevision != "abc123" || len(st.ManagedResources) != 1 {
		t.Fatalf("legacy status lost: %+v %v", st, err)
	}
	st.ManagedResources[0].CreateIndex = 42
	st.ManagedResources[0].NodePool = "production"
	st.Project = "commerce"
	st.PendingSync = &store.SyncOperation{ID: "operation", Action: "rollback", Revision: "new", Phase: "Queued"}
	st.VersionHistory = []store.ApplicationVersion{{Revision: "new", Actor: "operator", Action: "rollback", DeployedAt: time.Now().UTC()}}
	st.RevisionOverride = &store.RevisionOverride{Revision: "new", Actor: "operator", UpdatedAt: time.Now().UTC()}
	st.Hooks = []store.HookStatus{{Name: "migrate", State: "Succeeded"}}
	st.RolloutStarted = true
	st.RolloutControl = &store.RolloutControl{State: store.RolloutPaused, Revision: "new", Actor: "operator"}
	if err := backend.PutStatus(ctx, *st); err != nil {
		t.Fatal(err)
	}
	st.PendingSync.Phase = "Running"
	if err := backend.PutStatus(ctx, *st); err != nil {
		t.Fatal(err)
	}
	got, err := backend.GetStatus(ctx, "default", "frontend")
	if err != nil || got == nil || got.Project != "commerce" || !got.RolloutStarted || got.PendingSync == nil ||
		got.PendingSync.Phase != "Running" || len(got.Hooks) != 1 || got.ManagedResources[0].CreateIndex != 42 || got.ManagedResources[0].NodePool != "production" {
		t.Fatalf("deployment state lost: %+v %v", got, err)
	}
	if got.RolloutControl == nil || *got.RolloutControl != *st.RolloutControl {
		t.Fatalf("rollout control lost: %+v", got.RolloutControl)
	}
	if got.PendingSync.Action != "rollback" || len(got.VersionHistory) != 1 || got.VersionHistory[0] != st.VersionHistory[0] ||
		got.RevisionOverride == nil || *got.RevisionOverride != *st.RevisionOverride {
		t.Fatalf("version history or rollback pin lost: %+v", got)
	}
}

func TestStatusJSONDistinguishesLegacyRegionalTargetsFromGeneratedApplications(t *testing.T) {
	var legacy store.ApplicationStatus
	if err := json.Unmarshal([]byte(`{
		"application":"demo-west","namespace":"default","application_set":"demo",
		"destination_region":"west","orphaned":true,"managed_resources":[{"kind":"Job","name":"web"}]
	}`), &legacy); err != nil {
		t.Fatal(err)
	}
	if legacy.ApplicationSet != "" || legacy.RegionalDeployment != "demo" || legacy.DestinationRegion != "west" ||
		!legacy.Orphaned || len(legacy.ManagedResources) != 1 {
		t.Fatalf("unmigrated regional target: %+v", legacy)
	}

	for _, status := range []store.ApplicationStatus{
		legacy,
		{Application: "generated", Namespace: "default", ApplicationSet: "demo", DestinationRegion: "west"},
		{Application: "standalone", Namespace: "default"},
	} {
		encoded, err := status.MarshalCompact()
		if err != nil {
			t.Fatal(err)
		}
		var decoded store.ApplicationStatus
		if err := json.Unmarshal(encoded, &decoded); err != nil {
			t.Fatal(err)
		}
		if decoded.ApplicationSet != status.ApplicationSet || decoded.RegionalDeployment != status.RegionalDeployment {
			t.Fatalf("generation origin lost after roundtrip: got %+v, want %+v", decoded, status)
		}
	}
}
