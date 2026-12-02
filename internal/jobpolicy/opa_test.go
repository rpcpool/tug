package jobpolicy

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/reconciler"
)

func TestOPAAllowSendsOnlyDeclaredFields(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/data/tug/placement/decision" ||
			r.URL.Query().Get("strict-builtin-errors") != "true" || r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("unexpected request %s %s, content type %q", r.Method, r.URL, r.Header.Get("Content-Type"))
		}
		body, err := io.ReadAll(r.Body)
		want := `{"input":{"version":1,"project":"payments","region":"global","namespace":"staging","job":{"id":"hello","name":"hello","type":"service","node_pool":"general","datacenters":["dc1"],"groups":[{"name":"api","count":2,"tasks":[{"name":"web","driver":"docker","image":"example.com/hello@sha256:1234","cpu":250,"cores":1,"memory_mb":128,"memory_max_mb":256},{"name":"other","driver":"docker"}]}]}}}`
		if err != nil || string(body) != want {
			t.Errorf("unexpected policy input %s (%v)", body, err)
		}
		io.WriteString(w, `{"decision_id":"example","result":{"allow":true}}`)
	}))
	defer server.Close()

	opa := newTestOPA(t, server.URL)
	id, kind, pool, groupName := "hello", "service", "general", "api"
	count, cpu, cores, memory, memoryMax := 2, 250, 1, 128, 256
	findings, err := opa.EvaluateJob(t.Context(), reconciler.JobPolicyInput{
		Project: "payments", Region: "global", Namespace: "staging",
		Job: &api.Job{
			ID: &id, Name: &id, Type: &kind, NodePool: &pool, Datacenters: []string{"dc1"},
			Meta:    map[string]string{"secret": "job metadata"},
			Payload: []byte("job payload"),
			TaskGroups: []*api.TaskGroup{{
				Name: &groupName, Count: &count,
				Tasks: []*api.Task{{
					Name: "web", Driver: "docker",
					Env: map[string]string{"PASSWORD": "environment"},
					Config: map[string]any{
						"image": "example.com/hello@sha256:1234",
						"auth":  map[string]string{"password": "registry credential"},
					},
					Resources: &api.Resources{CPU: &cpu, Cores: &cores, MemoryMB: &memory, MemoryMaxMB: &memoryMax},
				}, {
					Name: "other", Driver: "docker",
					Config: map[string]any{"image": "https://account:password@example.com/image"},
				}},
			}},
		},
	})
	if err != nil || len(findings) != 0 {
		t.Fatalf("expected allow, got %v, %v", findings, err)
	}
}

func TestOPADecisions(t *testing.T) {
	tests := []struct {
		name     string
		status   int
		body     string
		messages []string
		wantErr  string
	}{
		{name: "deny", body: `{"result":{"allow":false,"messages":["first reason"," ","second reason"]}}`, messages: []string{"first reason", "second reason"}},
		{name: "deny without reason", body: `{"result":{"allow":false}}`, messages: []string{"OPA denied this job"}},
		{name: "undefined", body: `{}`, wantErr: "boolean result.allow"},
		{name: "null result", body: `{"result":null}`, wantErr: "boolean result.allow"},
		{name: "null allow", body: `{"result":{"allow":null}}`, wantErr: "boolean result.allow"},
		{name: "wrong allow type", body: `{"result":{"allow":"true"}}`, wantErr: "invalid decision"},
		{name: "wrong messages type", body: `{"result":{"allow":true,"messages":[42]}}`, wantErr: "invalid decision"},
		{name: "invalid JSON", body: `{"error message"`, wantErr: "invalid decision"},
		{name: "trailing JSON", body: `{"result":{"allow":true}} {}`, wantErr: "invalid decision"},
		{name: "server error", status: http.StatusServiceUnavailable, body: "private upstream details", wantErr: "HTTP 503"},
		{name: "oversized body", body: `{"result":{"allow":true}}` + strings.Repeat(" ", maxResponseBytes), wantErr: "size limit"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tt.status != 0 {
					w.WriteHeader(tt.status)
				}
				io.WriteString(w, tt.body)
			}))
			defer server.Close()
			opa := newTestOPA(t, server.URL)
			findings, err := opa.EvaluateJob(t.Context(), reconciler.JobPolicyInput{Job: &api.Job{}})
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) || strings.Contains(err.Error(), tt.body) || len(findings) != 0 {
					t.Fatalf("expected safe error containing %q, got %v, %v", tt.wantErr, findings, err)
				}
				return
			}
			if err != nil || len(findings) != len(tt.messages) {
				t.Fatalf("expected denial %v, got %v, %v", tt.messages, findings, err)
			}
			for i, finding := range findings {
				if finding.Code != "opa_denied" || finding.Message != tt.messages[i] {
					t.Errorf("unexpected denial %+v", finding)
				}
			}
		})
	}
}

func TestOPADoesNotFollowRedirects(t *testing.T) {
	destination := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("OPA request followed a redirect")
		io.WriteString(w, `{"result":{"allow":true}}`)
	}))
	defer destination.Close()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, destination.URL, http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	opa := newTestOPA(t, server.URL)
	findings, err := opa.EvaluateJob(t.Context(), reconciler.JobPolicyInput{Job: &api.Job{}})
	if err == nil || !strings.Contains(err.Error(), "HTTP 307") || len(findings) != 0 {
		t.Fatalf("expected redirect error, got %v, %v", findings, err)
	}
}

func TestOPATimeout(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		<-release
	}))
	defer server.Close()
	defer close(release)
	opa := newTestOPA(t, server.URL)
	opa.client.Timeout = 20 * time.Millisecond
	findings, err := opa.EvaluateJob(t.Context(), reconciler.JobPolicyInput{Job: &api.Job{}})
	if err == nil || !strings.Contains(err.Error(), "timed out") || len(findings) != 0 {
		t.Fatalf("expected timeout, got %v, %v", findings, err)
	}
}

func TestOPAEndpointValidation(t *testing.T) {
	const path = "/v1/data/tug/placement/decision"
	for _, endpoint := range []string{"https://opa.example.com" + path, "http://127.0.0.1:8181" + path, "http://[::1]" + path} {
		if _, err := NewOPA(endpoint); err != nil {
			t.Errorf("rejected endpoint %s: %v", endpoint, err)
		}
	}
	for _, endpoint := range []string{
		path, "http://localhost" + path, "http://opa.example.com" + path,
		"ftp://127.0.0.1" + path, "https://example.com/", "https://example.com/v1/data/",
		"https://example.com/v1/data/tug//decision", "https://example.com/v1/data/tug/../decision",
		"https://example.com/v1/data/tug%2fdecision", "https://example.com" + path + "#fragment",
		"https://example.com" + path + "?query=value", "https://user:password@example.com" + path,
	} {
		if _, err := NewOPA(endpoint); err == nil || strings.Contains(err.Error(), "password") {
			t.Errorf("expected safe error for an invalid endpoint, got %v", err)
		}
	}
}

func newTestOPA(t *testing.T, endpoint string) *OPA {
	t.Helper()
	opa, err := NewOPA(endpoint + "/v1/data/tug/placement/decision")
	if err != nil {
		t.Fatal(err)
	}
	return opa
}
