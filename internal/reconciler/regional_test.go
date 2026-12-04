package reconciler_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/git"
	"github.com/rpcpool/triton/internal/operator"
	"github.com/rpcpool/triton/internal/reconciler"
	"github.com/rpcpool/triton/internal/spec"
	"github.com/rpcpool/triton/internal/store"
)

func TestRegionalDeploymentRegistersRenderedJobsInEachRegion(t *testing.T) {
	t.Run("shared client", func(t *testing.T) { testRegionalDeployment(t, false) })
	t.Run("separate job client", func(t *testing.T) { testRegionalDeployment(t, true) })
}

func testRegionalDeployment(t *testing.T, separate bool) {
	t.Helper()
	dir := t.TempDir()
	job := `job "guestbook" {
  region = "global"
  datacenters = ["dc1"]
  group "web" {
    count = var.replicas
    task "web" {
      driver = "docker"
      config {
        image = var.image
      }
    }
  }
}`
	if err := os.WriteFile(filepath.Join(dir, "guestbook.nomad.hcl"), []byte(job), 0600); err != nil {
		t.Fatal(err)
	}
	apps, err := spec.ParseApplicationBytes([]byte(`
regional_deployments:
  - name: guestbook
    template:
      source:
        repo_url: `+dir+`
        variables:
          image: guestbook:stable
      sync_policy:
        automated: true
    targets:
      - region: us-east
        variables: {replicas: "2"}
      - region: eu-west
        namespace: guestbook
        variables: {replicas: "3", image: "guestbook:canary"}
`), "guestbook.regional.yaml")
	if err != nil {
		t.Fatal(err)
	}

	registrations := make(chan *api.Job, 2)
	newServer := func(token string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			want := "shared-client"
			if separate && r.URL.Query().Get("region") == "us-east" {
				want = "regional-client"
			}
			if token != want || r.Header.Get("X-Nomad-Token") != want {
				t.Errorf("request %s %s reached the wrong regional client", r.Method, r.URL)
				http.Error(w, "wrong client", http.StatusForbidden)
				return
			}
			switch r.URL.Path {
			case "/v1/job/guestbook/plan":
				_, _ = w.Write([]byte(`{"Diff":{"Type":"Added"}}`))
			case "/v1/job/guestbook":
				http.NotFound(w, r)
			case "/v1/jobs":
				var request api.JobRegisterRequest
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
					t.Error(err)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if request.Job == nil || request.Job.Region == nil || *request.Job.Region != r.URL.Query().Get("region") {
					t.Error("register request and job disagree on region")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if !request.EnforceIndex || request.JobModifyIndex != 0 {
					t.Error("expected a create-only registration")
				}
				registrations <- request.Job
				_, _ = w.Write([]byte(`{"EvalID":"registered"}`))
			default:
				t.Errorf("unexpected request %s %s", r.Method, r.URL)
				http.NotFound(w, r)
			}
		}))
	}
	newClient := func(token string) *api.Client {
		t.Helper()
		server := newServer(token)
		t.Cleanup(server.Close)
		client, err := api.NewClient(&api.Config{Address: server.URL, SecretID: token})
		if err != nil {
			t.Fatal(err)
		}
		return client
	}
	backend := reconciler.NewNomadBackend(newClient("shared-client"))
	if separate {
		backend.DefaultJobRegion = "eu-west"
		backend.JobRegions = map[string]reconciler.NomadJobsAPI{
			"us-east": newClient("regional-client").Jobs(),
		}
	}
	fetcher, err := git.NewRepositoryFetcher(t.TempDir(), git.SSHConfig{})
	if err != nil {
		t.Fatal(err)
	}
	controller := reconciler.NewApplicationReconciler(
		reconciler.NewStaticAppProvider(apps...), fetcher,
		backend, store.NewMemoryStore(), nil,
	)
	for _, app := range apps {
		_, err := controller.Reconcile(context.Background(), operator.Request{
			Key: operator.Key{Kind: "Application", Name: app.Name, Namespace: app.Namespace},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if separate {
		missing := apps[0]
		missing.Destination.Region = "unconfigured"
		if _, err := controller.Plan(t.Context(), missing); err == nil || !strings.Contains(err.Error(), "no Nomad job client") {
			t.Fatalf("expected the unconfigured destination to fail closed, got %v", err)
		}
	}
	close(registrations)
	expected := map[string]struct {
		namespace string
		count     int
		image     string
	}{
		"us-east": {"default", 2, "guestbook:stable"},
		"eu-west": {"guestbook", 3, "guestbook:canary"},
	}
	for registered := range registrations {
		region := *registered.Region
		want, ok := expected[region]
		group := registered.TaskGroups[0]
		if !ok || *registered.Namespace != want.namespace || *group.Count != want.count || group.Tasks[0].Config["image"] != want.image {
			t.Errorf("unexpected registration for %s: namespace=%s count=%d config=%v", region, *registered.Namespace, *group.Count, group.Tasks[0].Config)
		}
		delete(expected, region)
	}
	if len(expected) > 0 {
		t.Fatalf("missing registrations for %v", expected)
	}
}
