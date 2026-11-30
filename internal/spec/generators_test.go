package spec_test

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/rpcpool/triton/internal/spec"
)

func TestApplicationSetListFormats(t *testing.T) {
	tests := map[string]string{
		"generated.appset.hcl": `
application_set "service" {
  template {
    name = "app-{{ .id }}"
    namespace = "{{ .environment }}"
    project = "{{ .team }}"
    description = "Services in {{ .environment }}"
    labels = { "{{ .label }}" = "{{ .id }}" }
    source {
      repo_url = "{{ .repo }}"
      path = "apps/{{ .id }}"
      target_revision = "{{ .revision }}"
      poll_interval = "{{ .interval }}"
      variables = { location = "{{ .region }}" }
    }
    destination {
      region = "{{ .region }}"
      namespace = "workloads-{{ .environment }}"
    }
    sync_policy {
      automated = true
    }
  }
  generator {
    list {
      elements = [{id = "east", environment = "production", team = "services", label = "target", repo = "https://example.org/repo.git", revision = "main", interval = "30s", region = "us-east"}]
    }
  }
}
`,
		"generated.appset.yaml": `
application_sets:
  - name: service
    template:
      name: "app-{{ .id }}"
      namespace: "{{ .environment }}"
      project: "{{ .team }}"
      description: "Services in {{ .environment }}"
      labels: {"{{ .label }}": "{{ .id }}"}
      source:
        repo_url: "{{ .repo }}"
        path: "apps/{{ .id }}"
        target_revision: "{{ .revision }}"
        poll_interval: "{{ .interval }}"
        variables: {location: "{{ .region }}"}
      destination:
        region: "{{ .region }}"
        namespace: "workloads-{{ .environment }}"
      sync_policy:
        automated: true
    generators:
      - list:
          elements: [{id: east, environment: production, team: services, label: target, repo: "https://example.org/repo.git", revision: main, interval: 30s, region: us-east}]
`,
		"generated.appset.json": `
{"application_sets": [{
  "name": "service",
  "template": {
    "name": "app-{{ .id }}",
    "namespace": "{{ .environment }}",
    "project": "{{ .team }}",
    "description": "Services in {{ .environment }}",
    "labels": {"{{ .label }}": "{{ .id }}"},
    "source": {
      "repo_url": "{{ .repo }}",
      "path": "apps/{{ .id }}",
      "target_revision": "{{ .revision }}",
      "poll_interval": "{{ .interval }}",
      "variables": {"location": "{{ .region }}"}
    },
    "destination": {"region": "{{ .region }}", "namespace": "workloads-{{ .environment }}"},
    "sync_policy": {"automated": true}
  },
  "generators": [{"list": {"elements": [
    {"id": "east", "environment": "production", "team": "services", "label": "target", "repo": "https://example.org/repo.git", "revision": "main", "interval": "30s", "region": "us-east"}
  ]}}]
}]}
`,
	}
	want := spec.Application{
		Name: "app-east", Namespace: "production", Project: "services", Description: "Services in production",
		Labels: map[string]string{"target": "east"}, ApplicationSet: "service",
		Source: spec.Source{
			RepoURL: "https://example.org/repo.git", Path: "apps/east", TargetRevision: "main", PollInterval: "30s",
			Variables: map[string]string{"location": "us-east"},
		},
		Destination: spec.Destination{Region: "us-east", Namespace: "workloads-production"},
		SyncPolicy:  spec.SyncPolicy{Automated: true},
	}
	for name, input := range tests {
		t.Run(name, func(t *testing.T) {
			apps, err := spec.ParseApplicationBytes([]byte(input), name)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(apps, []spec.Application{want}) {
				t.Fatalf("generated apps %+v, want %+v", apps, want)
			}
		})
	}
}

func TestMatrixApplicationSetGitDirectories(t *testing.T) {
	const set = `
application_set "workloads" {
  template {
    name = "{{ .path_basename }}-{{ .region }}"
    project = "workloads"
    source {
      repo_url = "https://example.org/catalog.git"
      path = "{{ .path }}"
    }
    destination {
      region = "{{ .region }}"
    }
  }
  generator {
    matrix {
      generator {
        git {
          repo_url = "https://example.org/catalog.git"
          target_revision = "production"
          directories = ["apps/*", "apps/api"]
        }
      }
      generator {
        list {
          elements = [{region = "west"}, {region = "east"}]
        }
      }
    }
  }
}
`
	specDir := t.TempDir()
	writeGeneratorSpec(t, specDir, "workloads.appset.hcl", set)
	specs, err := spec.ReadApplications(specDir)
	if err != nil {
		t.Fatal(err)
	}
	if names := specs.ApplicationSetNames(); !reflect.DeepEqual(names, []string{"workloads"}) {
		t.Fatalf("declared sets: %v", names)
	}
	if _, err := specs.Expand(t.Context(), nil); err == nil || !strings.Contains(err.Error(), "requires a Git fetcher") {
		t.Fatalf("expected missing Git fetcher error, got %v", err)
	}
	root := t.TempDir()
	for _, dir := range []string{"apps/worker", "apps/api", "apps/.git"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	writeGeneratorSpec(t, filepath.Join(root, "apps"), "README.md", "not a directory")
	fetched, released := 0, 0
	apps, err := specs.Expand(t.Context(), func(_ context.Context, project string, source spec.Source) (string, func(), error) {
		fetched++
		if project != "workloads" || source.RepoURL != "https://example.org/catalog.git" || source.TargetRevision != "production" || source.Path != "." {
			t.Fatalf("unexpected generator project or source: %q %+v", project, source)
		}
		return root, func() { released++ }, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if fetched != 1 || released != 1 {
		t.Fatalf("checkout fetched %d times and released %d times", fetched, released)
	}
	var names []string
	for _, app := range apps {
		names = append(names, app.Name)
		if app.ApplicationSet != "workloads" || app.RegionalDeployment != "" || app.Source.Path != "apps/"+strings.Split(app.Name, "-")[0] {
			t.Fatalf("unexpected generated app: %+v", app)
		}
	}
	if want := []string{"api-east", "api-west", "worker-east", "worker-west"}; !reflect.DeepEqual(names, want) {
		t.Fatalf("generated names %v, want %v", names, want)
	}
}

func TestGitGeneratorCannotScanOutsideCheckout(t *testing.T) {
	specDir := t.TempDir()
	writeGeneratorSpec(t, specDir, "escape.appset.yaml", `
application_sets:
  - name: escape
    template: {name: "{{ .path_basename }}", source: {repo_url: "."}}
    generators:
      - git: {repo_url: ".", directories: ["apps/*"]}
`)
	root, outside := t.TempDir(), t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "apps"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "apps", "outside")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	released := false
	_, err := spec.LoadApplicationsFromDirWithGenerators(t.Context(), specDir, func(context.Context, string, spec.Source) (string, func(), error) {
		return root, func() { released = true }, nil
	})
	if err == nil || !strings.Contains(err.Error(), "apps/outside") || !released {
		t.Fatalf("outside symlink error %v, checkout released=%v", err, released)
	}
}

func TestGeneratedApplicationSetValidation(t *testing.T) {
	template := `
application_sets:
  - name: unique
    template: {name: '{{ .region }}', source: {repo_url: "."}}
    generators:
`
	for name, test := range map[string]struct{ generators, want string }{
		"missing parameter":     {"      - list: {elements: [{other: east}]}\n", "map has no entry"},
		"duplicate application": {"      - list: {elements: [{region: east}, {region: east}]}\n", "duplicate application"},
		"matrix conflict": {`      - matrix:
          generators:
            - list: {elements: [{region: east}]}
            - list: {elements: [{region: west}]}
`, "conflicts on parameter"},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := spec.ParseApplicationBytes([]byte(template+test.generators), "invalid.appset.yaml"); err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("expected %q, got %v", test.want, err)
			}
		})
	}
	dir := t.TempDir()
	writeGeneratorSpec(t, dir, "one.appset.yaml", template+"      - list: {elements: [{region: east}]}\n")
	writeGeneratorSpec(t, dir, "two.appset.yaml", template+"      - list: {elements: [{region: west}]}\n")
	if _, err := spec.LoadApplicationsFromDir(dir); err == nil || !strings.Contains(err.Error(), "duplicate application set") {
		t.Fatalf("expected duplicate set name, got %v", err)
	}
}

func TestRegionalDeploymentAndLegacyHaveSameRollout(t *testing.T) {
	const body = ` "web" {
  template {
    source { repo_url = "." }
  }
  target "east" {}
  target "west" {}
  rollout {
    group "canary" { regions = ["east"] }
    group "global" { regions = ["west"] }
  }
}`
	current, err := spec.ParseApplicationBytes([]byte("regional_deployment"+body), "web.regional.hcl")
	if err != nil {
		t.Fatal(err)
	}
	legacy, err := spec.ParseApplicationBytes([]byte("application_set"+body), "web.appset.hcl")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(current, legacy) || len(current) != 2 || current[0].Rollout == nil {
		t.Fatalf("regional and legacy definitions differ: %+v %+v", current, legacy)
	}
	if current[0].RegionalDeployment != "web" || current[0].ApplicationSet != "" {
		t.Fatalf("unexpected regional identity: %+v", current[0])
	}
}

func writeGeneratorSpec(t *testing.T, dir, name, input string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(input), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestGitFilesGenerateApplications(t *testing.T) {
	dir := t.TempDir()
	for file, data := range map[string]string{
		"east.yaml": "name: east\nreplicas: 2\n",
		"west.json": `{"name":"west","replicas":3}`,
	} {
		if err := os.WriteFile(filepath.Join(dir, file), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	cfg := filepath.Join(t.TempDir(), "files.appset.hcl")
	if err := os.WriteFile(cfg, []byte(`
application_set "sites" {
 generator {
  git {
   repo_url = "fixture"
   files = ["*.yaml", "*.json"]
  }
 }
 template {
  name = "{{ .name }}"
  source {
   repo_url = "fixture"
   variables = { replicas = "{{ .replicas }}" }
  }
 }
}
`), 0600); err != nil {
		t.Fatal(err)
	}
	apps, err := spec.LoadApplicationsFromDirWithGenerators(context.Background(), cfg, func(_ context.Context, _ string, _ spec.Source) (string, func(), error) {
		return dir, nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(apps) != 2 || apps[0].ApplicationSet != "sites" || apps[0].Name != "east" ||
		apps[0].Source.Variables["replicas"] != "2" || apps[1].Name != "west" || apps[1].Source.Variables["replicas"] != "3" {
		t.Fatalf("unexpected generated applications: %+v", apps)
	}
}
