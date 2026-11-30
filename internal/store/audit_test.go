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

	"github.com/rpcpool/triton/internal/store"
)

func auditEvent(id string, at time.Time) store.AuditEvent {
	return store.AuditEvent{
		ID: id, At: at, Actor: "oidc-subject", ActorName: "operator@example.test",
		Action: "sync", Project: "payments", Target: "default/api", Outcome: "accepted",
	}
}

func TestMemoryAuditStoreAppendAndPaginate(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	audit := store.NewMemoryAuditStore()
	for i, id := range []string{"one", "two", "three"} {
		if err := audit.AppendAudit(ctx, auditEvent(id, base.Add(time.Duration(i)*time.Second))); err != nil {
			t.Fatal(err)
		}
	}
	if err := audit.AppendAudit(ctx, auditEvent("three", base.Add(3*time.Second))); err == nil {
		t.Fatal("duplicate event ID was accepted")
	}
	page, err := audit.ListAudit(ctx, time.Time{}, 2, nil)
	if err != nil || len(page) != 2 || page[0].ID != "three" || page[1].ID != "two" {
		t.Fatalf("latest-first page: %+v, %v", page, err)
	}
	page, err = audit.ListAudit(ctx, page[1].At, 2, nil)
	if err != nil || len(page) != 1 || page[0].ID != "one" {
		t.Fatalf("exclusive before cursor: %+v, %v", page, err)
	}
	if err := audit.AppendAudit(ctx, store.AuditEvent{ID: "bad"}); err == nil {
		t.Fatal("incomplete event was accepted")
	}
}

func TestConsulAuditStoreAppendOnlyAndList(t *testing.T) {
	var mu sync.Mutex
	kv := make(map[string][]byte)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		key := strings.TrimPrefix(r.URL.Path, "/v1/kv/")
		switch r.Method {
		case http.MethodPut:
			if r.URL.Query().Get("cas") == "0" {
				if _, exists := kv[key]; exists {
					w.WriteHeader(http.StatusOK)
					_, _ = io.WriteString(w, "false")
					return
				}
			}
			body, _ := io.ReadAll(r.Body)
			kv[key] = body
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "true")
		case http.MethodGet:
			if r.URL.Query().Get("recurse") == "true" {
				var pairs []map[string]string
				for k, value := range kv {
					if strings.HasPrefix(k, key) {
						pairs = append(pairs, map[string]string{"Key": k, "Value": base64.StdEncoding.EncodeToString(value)})
					}
				}
				if len(pairs) == 0 {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				_ = json.NewEncoder(w).Encode(pairs)
				return
			}
			if value, exists := kv[key]; exists {
				_, _ = w.Write(value)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	base := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	audit := store.NewConsulAuditStore(store.ConsulAuditConfig{Address: srv.URL, Prefix: "tug/audit", HTTPClient: srv.Client()})
	for i, id := range []string{"older", "newer"} {
		if err := audit.AppendAudit(ctx, auditEvent(id, base.Add(time.Duration(i)*time.Second))); err != nil {
			t.Fatal(err)
		}
	}
	if err := audit.AppendAudit(ctx, auditEvent("newer", base.Add(time.Second))); err == nil {
		t.Fatal("Consul CAS accepted a duplicate event key")
	}
	page, err := audit.ListAudit(ctx, time.Time{}, 10, nil)
	if err != nil || len(page) != 2 || page[0].ID != "newer" || page[1].ID != "older" {
		t.Fatalf("Consul audit list: %+v, %v", page, err)
	}
}

func TestNomadVarAuditStoreAppendAndList(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	vars := &fakeNomadVars{}
	audit := store.NewNomadVarAuditStoreWithAPI(vars, "default", "tug/audit")
	if err := audit.AppendAudit(ctx, auditEvent("older", base)); err != nil {
		t.Fatal(err)
	}
	if err := audit.AppendAudit(ctx, auditEvent("newer", base.Add(time.Second))); err != nil {
		t.Fatal(err)
	}
	for path := range vars.vars {
		if strings.Contains(path, ".") {
			t.Fatalf("Nomad audit path contains unsupported punctuation: %q", path)
		}
	}
	if err := audit.AppendAudit(ctx, auditEvent("newer", base.Add(time.Second))); err == nil {
		t.Fatal("Nomad Variables audit store accepted a duplicate event")
	}
	page, err := audit.ListAudit(ctx, time.Time{}, 10, nil)
	if err != nil || len(page) != 2 || page[0].ID != "newer" || page[1].ID != "older" {
		t.Fatalf("Nomad Variables audit list: %+v, %v", page, err)
	}
}
