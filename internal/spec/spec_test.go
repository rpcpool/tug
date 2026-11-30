package spec_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rpcpool/triton/internal/spec"
)

func TestParseApplicationFormats(t *testing.T) {
	hclInput := `
application "billing" {
  namespace   = "finance"
  description = "Billing microservice"

  source {
    repo_url        = "https://example.org/billing.git"
    path            = "nomad/overlays/prod"
    target_revision = "v1.4.0"
    poll_interval   = "45s"
  }

  destination {
    namespace = "finance"
    region    = "global"
  }

  sync_policy {
    automated = true
    prune     = true
    self_heal = true
  }
}
`
	apps, err := spec.ParseApplicationBytes([]byte(hclInput), "billing.app.hcl")
	if err != nil {
		t.Fatalf("ParseApplicationBytes HCL: %v", err)
	}
	if len(apps) != 1 {
		t.Fatalf("expected 1 app, got %d", len(apps))
	}
	app := apps[0]
	if app.Name != "billing" || app.Namespace != "finance" {
		t.Fatalf("unexpected app identity: %+v", app)
	}
	if !app.SyncPolicy.Automated || !app.SyncPolicy.Prune || !app.SyncPolicy.SelfHeal {
		t.Fatalf("expected all sync_policy flags true: %+v", app.SyncPolicy)
	}
	if got := app.Source.ParsedPollInterval(); got != 45*time.Second {
		t.Fatalf("expected 45s poll interval, got %v", got)
	}

	yamlInput := `
name: search
namespace: default
source:
  repo_url: https://example.org/search.git
  path: deploy
  target_revision: main
sync_policy:
  automated: true
  prune: false
  self_heal: true
`
	yamlApps, err := spec.ParseApplicationBytes([]byte(yamlInput), "search.app.yaml")
	if err != nil {
		t.Fatalf("ParseApplicationBytes YAML: %v", err)
	}
	if len(yamlApps) != 1 || yamlApps[0].Name != "search" {
		t.Fatalf("unexpected YAML app: %+v", yamlApps)
	}

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "billing.app.hcl"), []byte(hclInput), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "search.app.yaml"), []byte(yamlInput), 0o644); err != nil {
		t.Fatal(err)
	}

	loaded, err := spec.LoadApplicationsFromDir(dir)
	if err != nil {
		t.Fatalf("LoadApplicationsFromDir: %v", err)
	}
	if len(loaded) != 2 {
		t.Fatalf("expected 2 loaded apps, got %d", len(loaded))
	}
}

func TestExpandApplicationSetFormats(t *testing.T) {
	inputs := map[string]string{
		"example.appset.hcl": `
application_set "api" {
  template {
    namespace = "platform"
    source {
      repo_url = "https://example.org/api.git"
      variables = { image = "stable", color = "blue" }
    }
    sync_policy {
      automated = true
    }
  }
  target "east" {
    namespace = "api-east"
    variables = { image = "canary" }
  }
  target "west" {}
}
`,
		"example.appset.yaml": `
application_sets:
  - name: api
    template:
      namespace: platform
      source:
        repo_url: https://example.org/api.git
        variables:
          image: stable
          color: blue
      sync_policy:
        automated: true
    targets:
      - region: east
        namespace: api-east
        variables:
          image: canary
      - region: west
`,
		"example.appset.json": `
{
  "application_sets": [
    {
      "name": "api",
      "template": {
        "namespace": "platform",
        "source": {
          "repo_url": "https://example.org/api.git",
          "variables": {"image": "stable", "color": "blue"}
        },
        "sync_policy": {"automated": true}
      },
      "targets": [
        {"region": "east", "namespace": "api-east", "variables": {"image": "canary"}},
        {"region": "west"}
      ]
    }
  ]
}
`,
	}

	for name, input := range inputs {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, name), []byte(input), 0o644); err != nil {
				t.Fatal(err)
			}
			apps, err := spec.LoadApplicationsFromDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			if len(apps) != 2 {
				t.Fatalf("got %d applications, want 2", len(apps))
			}
			east, west := apps[0], apps[1]
			if east.KeyName() != "platform/api-east" || east.Destination != (spec.Destination{Region: "east", Namespace: "api-east"}) {
				t.Fatalf("unexpected east application: %+v", east)
			}
			if west.KeyName() != "platform/api-west" || west.Destination != (spec.Destination{Region: "west", Namespace: "platform"}) {
				t.Fatalf("unexpected west application: %+v", west)
			}
			if !east.SyncPolicy.Automated || east.Source.Path != "." || east.Source.RepoURL != "https://example.org/api.git" {
				t.Fatalf("shared configuration and defaults missing: %+v", east)
			}
			if east.Source.Variables["image"] != "canary" || east.Source.Variables["color"] != "blue" || west.Source.Variables["image"] != "stable" {
				t.Fatalf("unexpected variables: east %v, west %v", east.Source.Variables, west.Source.Variables)
			}
			east.Source.Variables["color"] = "green"
			if west.Source.Variables["color"] != "blue" {
				t.Fatal("target variables alias each other")
			}
		})
	}
}

func TestApplicationSetConflictsWithStandaloneApp(t *testing.T) {
	const set = `
application_set "api" {
  template {
    source { repo_url = "." }
  }
  target "east" {}
}
`
	const standalone = `
application "api-east" {
  source { repo_url = "." }
}
`
	dir := t.TempDir()
	setPath := filepath.Join(dir, "api.appset.hcl")
	appPath := filepath.Join(dir, "east.app.hcl")
	if err := os.WriteFile(setPath, []byte(set), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(appPath, []byte(standalone), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{dir, setPath} {
		if path == setPath {
			if err := os.WriteFile(setPath, []byte(set+standalone), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := spec.LoadApplicationsFromDir(path); err == nil || !strings.Contains(err.Error(), `duplicate application "default/api-east"`) {
			t.Fatalf("expected duplicate application error, got %v", err)
		}
	}
}
