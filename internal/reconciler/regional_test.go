package reconciler_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/git"
	"github.com/rpcpool/triton/internal/operator"
	"github.com/rpcpool/triton/internal/reconciler"
	"github.com/rpcpool/triton/internal/spec"
	"github.com/rpcpool/triton/internal/store"
)

func TestRegionalDeploymentRegistersRenderedJobsInEachRegion(t *testing.T) {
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
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
			registrations <- request.Job
			_, _ = w.Write([]byte(`{"EvalID":"registered"}`))
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	cfg := api.DefaultConfig()
	cfg.Address = server.URL
	client, err := api.NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	fetcher, err := git.NewRepositoryFetcher(t.TempDir(), git.SSHConfig{})
	if err != nil {
		t.Fatal(err)
	}
	controller := reconciler.NewApplicationReconciler(
		reconciler.NewStaticAppProvider(apps...), fetcher,
		reconciler.NewNomadBackend(client), store.NewMemoryStore(), nil,
	)
	for _, app := range apps {
		_, err := controller.Reconcile(context.Background(), operator.Request{
			Key: operator.Key{Kind: "Application", Name: app.Name, Namespace: app.Namespace},
		})
		if err != nil {
			t.Fatal(err)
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
