package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rpcpool/triton/internal/operator"
	"github.com/rpcpool/triton/internal/reconciler"
	"github.com/rpcpool/triton/internal/spec"
	"github.com/rpcpool/triton/internal/store"
	"github.com/rpcpool/triton/internal/webhook"
	"github.com/rpcpool/triton/internal/webui"
)

func TestArtifactPinsRejectInvalidConfiguration(t *testing.T) {
	for _, command := range []string{"controller", "diff"} {
		t.Run(command, func(t *testing.T) {
			t.Setenv("TUG_APPS_DIR", "")
			t.Setenv("TUG_BOOTSTRAP_REPO", "")
			t.Setenv("TUG_ARTIFACT_PINS", "invalid JSON")
			err := run([]string{command}, io.Discard, io.Discard)
			if err == nil || !strings.Contains(err.Error(), "--artifact-pins") {
				t.Fatalf("expected an artifact pins configuration error, got %v", err)
			}
			err = run([]string{command, "--artifact-pins=[]"}, io.Discard, io.Discard)
			if err == nil || !strings.Contains(err.Error(), "--app") {
				t.Fatalf("expected a missing application configuration error, got %v", err)
			}
		})
	}
}

func TestAdmissionFileRejectsEmptyConfiguration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "admission.json")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TUG_ADMISSION_FILE", path)
	for _, command := range []string{"controller", "diff"} {
		t.Run(command, func(t *testing.T) {
			err := run([]string{command}, io.Discard, io.Discard)
			if err == nil || !strings.Contains(err.Error(), "parse --admission-file") {
				t.Fatalf("expected an admission configuration error, got %v", err)
			}
		})
	}
}

func TestBinaryVerificationRejectsInvalidConfiguration(t *testing.T) {
	t.Setenv("TUG_ARTIFACT_PINS", "")
	t.Setenv("TUG_ADMISSION_FILE", "")
	t.Setenv("TUG_BINARY_VERIFICATION", "invalid JSON")
	for _, command := range []string{"controller", "diff"} {
		t.Run(command, func(t *testing.T) {
			err := run([]string{command}, io.Discard, io.Discard)
			if err == nil || !strings.Contains(err.Error(), "--binary-verification") {
				t.Fatalf("expected a binary verification configuration error, got %v", err)
			}
		})
	}
}

func TestStatusEndpointAndCLISubcommand(t *testing.T) {
	mgr, err := operator.NewManager(operator.ManagerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	mem := store.NewMemoryStore()
	_ = mem.PutStatus(context.Background(), store.ApplicationStatus{
		Application:        "demo-app",
		Namespace:          "default",
		SyncStatus:         store.SyncStatusSynced,
		HealthStatus:       store.HealthStatusHealthy,
		LastSyncedRevision: "1234567890abcdef",
		ManagedResources: []store.ResourceRef{
			{Kind: store.ResourceKindJob, Namespace: "default", Name: "web", Hash: "abc"},
		},
		Message:   "reconciled 1 resources at revision 1234567",
		UpdatedAt: time.Now().UTC(),
	})

	srv := httptest.NewServer(NewStatusHTTPHandler(mgr, mem))
	defer srv.Close()

	var stdout, stderr bytes.Buffer
	if err := run([]string{"status", "--server", srv.URL}, &stdout, &stderr); err != nil {
		t.Fatalf("tug status failed: %v (stderr: %s)", err, stderr.String())
	}

	out := stdout.String()
	if !strings.Contains(out, "demo-app") || !strings.Contains(out, "Synced") || !strings.Contains(out, "1234567") {
		t.Fatalf("unexpected status output:\n%s", out)
	}
}

func TestAnonymousReadIsProjectScopedAndCannotSync(t *testing.T) {
	mgr, err := operator.NewManager(operator.ManagerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	mem := store.NewMemoryStore()
	for _, app := range []store.ApplicationStatus{
		{Application: "public-app", Namespace: "default", Project: "public"},
		{Application: "private-app", Namespace: "default", Project: "private"},
	} {
		if err := mem.PutStatus(context.Background(), app); err != nil {
			t.Fatal(err)
		}
	}
	auth := &webui.OIDC{}
	deploy := &deploymentHTTP{access: webui.Access{
		AnonymousRead: true,
		CanViewAnonymous: func(_ context.Context, status store.ApplicationStatus) bool {
			return status.Application == "public-app"
		},
	}}
	server := httptest.NewServer(statusHTTPHandler(mgr, mem, auth, deploy))
	defer server.Close()

	response, err := http.Get(server.URL + "/api/v1/applications")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var statuses []store.ApplicationStatus
	if err := json.NewDecoder(response.Body).Decode(&statuses); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || len(statuses) != 1 || statuses[0].Application != "public-app" {
		t.Fatalf("anonymous API returned %d with statuses %+v", response.StatusCode, statuses)
	}

	request, err := http.NewRequest(http.MethodPost, server.URL+"/applications/sync", strings.NewReader(""))
	if err != nil {
		t.Fatal(err)
	}
	response, err = http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusUnauthorized {
		t.Fatalf("anonymous sync returned %d, want 401", response.StatusCode)
	}

	request = httptest.NewRequest(http.MethodGet, "/application/plan?namespace=default&name=public-app", nil)
	planResponse := httptest.NewRecorder()
	server.Config.Handler.ServeHTTP(planResponse, request)
	if planResponse.Code != http.StatusSeeOther || planResponse.Header().Get("Location") != "/auth/login" {
		t.Fatalf("anonymous plan access returned %d with location %q", planResponse.Code, planResponse.Header().Get("Location"))
	}
}

func TestWebhookHTTPHandlerRoutesAndReconciles(t *testing.T) {
	mgr, err := operator.NewManager(operator.ManagerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	mem := store.NewMemoryStore()

	apps := []spec.Application{
		{
			Name:      "web-app",
			Namespace: "default",
			Source: spec.Source{
				RepoURL:        "git@github.com:example/web-app.git",
				TargetRevision: "main",
			},
		},
	}

	secret := "super-secret"
	ws := webhook.NewWebhookSource(func(_ context.Context) ([]spec.Application, error) {
		return apps, nil
	}, secret, nil)

	reconciled := make(chan operator.Key, 4)
	if err := operator.NewControllerBuilder(mgr).
		Named("test-webhook-app-controller").
		For(reconciler.KindApplication).
		Watches(ws).
		WithConcurrency(1).
		Complete(operator.ReconcileFunc(func(_ context.Context, req operator.Request) (operator.Result, error) {
			reconciled <- req.Key
			return operator.Result{}, nil
		})); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_ = mgr.Start(ctx)
	}()

	srv := httptest.NewServer(NewStatusHTTPHandler(mgr, mem, ws))
	defer srv.Close()

	payload := []byte(`{
		"ref": "refs/heads/main",
		"after": "abcdef1234567890abcdef1234567890abcdef12",
		"repository": {
			"clone_url": "https://github.com/example/web-app.git"
		}
	}`)
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(payload)
	sig := "sha256=" + hex.EncodeToString(mac.Sum(nil))

	for _, endpoint := range []string{"/api/v1/webhooks/git", "/webhooks/git"} {
		req, err := http.NewRequest(http.MethodPost, srv.URL+endpoint, bytes.NewReader(payload))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-GitHub-Event", "push")
		req.Header.Set("X-Hub-Signature-256", sig)

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST %s failed: %v", endpoint, err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			t.Fatalf("POST %s returned %d, want 200", endpoint, resp.StatusCode)
		}

		var wr webhook.Response
		if err := json.NewDecoder(resp.Body).Decode(&wr); err != nil {
			t.Fatalf("decode webhook response: %v", err)
		}
		if wr.Status != "ok" || wr.Enqueued != 1 || len(wr.MatchedApplications) != 1 || wr.MatchedApplications[0] != "default/web-app" {
			t.Fatalf("unexpected webhook response from %s: %+v", endpoint, wr)
		}

		select {
		case key := <-reconciled:
			if key.Namespace != "default" || key.Name != "web-app" {
				t.Fatalf("unexpected reconciled key: %+v", key)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for reconciliation from %s", endpoint)
		}
	}
}

func TestParseNomadEventNamespaces(t *testing.T) {
	for _, tt := range []struct {
		name, single, list, errorContains string
		want                              []string
	}{
		{name: "omitted", want: []string{"*"}},
		{name: "single", single: "apps", want: []string{"apps"}},
		{name: "single wildcard", single: "*", want: []string{"*"}},
		{name: "plural wildcard", list: "*", want: []string{"*"}},
		{name: "plural deduplicates", list: "apps, services, apps", want: []string{"apps", "services"}},
		{name: "wildcard mixed", list: "apps,*", errorContains: "wildcard must be used alone"},
		{name: "empty entry", list: "apps,,services", errorContains: "empty entry"},
		{name: "legacy list", single: "apps,services", errorContains: "use --nomad-event-namespaces"},
		{name: "ambiguous", single: "*", list: "apps", errorContains: "set one of"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseNomadEventNamespaces(tt.single, tt.list)
			if tt.errorContains != "" {
				if err == nil || !strings.Contains(err.Error(), tt.errorContains) {
					t.Fatalf("expected error containing %q, got %v", tt.errorContains, err)
				}
				return
			}
			if err != nil || !slices.Equal(got, tt.want) {
				t.Fatalf("got %q, %v, want %q", got, err, tt.want)
			}
		})
	}
}

func TestControllerRejectsMixedNomadEventNamespaceSettings(t *testing.T) {
	t.Setenv("TUG_NOMAD_EVENT_NAMESPACE", "apps")
	t.Setenv("TUG_NOMAD_EVENT_NAMESPACES", "")
	if err := runController([]string{"--nomad-event-namespaces=services,worker"}, &bytes.Buffer{}, &bytes.Buffer{}); err == nil ||
		!strings.Contains(err.Error(), "set one of --nomad-event-namespace and --nomad-event-namespaces") {
		t.Fatalf("expected flag and environment conflict, got %v", err)
	}
}
