package manifest_test

import (
	"maps"
	"os"
	"path/filepath"
	"testing"

	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/manifest"
)

func TestLoadDirAllResourceTypesAndDeterminism(t *testing.T) {
	dir := t.TempDir()

	files := map[string]string{
		"waves.hcl": `
waves = {
  "Namespace/global/prod" = -2
  "Quota/global/prod-quota" = -1
  "Volume/prod/pgdata" = 0
  "Variable/prod/nomad/jobs/api" = 1
  "Job/prod/api" = 2
}
`,
		"01-prod.namespace.hcl": `
namespace "prod" {
  description = "Production workloads"
  quota       = "prod-quota"
}
`,
		"02-prod.quota.hcl": `
quota "prod-quota" {
  description = "Production CPU and Memory limit"
  limit {
    region = "global"
    region_limit {
      cpu    = 5000
      memory = 8192
    }
  }
}
`,
		"03-data.volume.hcl": `
volume "pgdata" {
  name      = "pgdata"
  namespace = "prod"
  type      = "csi"
  plugin_id = "nfs"
  capacity_min = 1073741824
  capacity_max = 10737418240
  capability {
    access_mode     = "single-node-writer"
    attachment_mode = "file-system"
  }
}
`,
		"04-config.var.hcl": `
variable "nomad/jobs/api" {
  namespace = "prod"
  items = {
    LOG_LEVEL = "info"
    PORT      = "8080"
  }
}
`,
		"05-api.nomad.hcl": `
job "api" {
  namespace   = "prod"
  datacenters = ["dc1"]
  type        = "service"

  group "server" {
    count = 2

    task "http" {
      driver = "docker"
      config {
        image = "example/api:v1.0.0"
        ports = ["http"]
      }
      resources {
        cpu    = 500
        memory = 256
      }
    }
  }
}
`,
	}

	for name, content := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	b1, err := manifest.LoadDir(dir, manifest.LoaderOptions{DefaultNamespace: "prod"})
	if err != nil {
		t.Fatalf("LoadDir: %v", err)
	}
	if len(b1.Namespaces) != 1 || len(b1.Quotas) != 1 || len(b1.Volumes) != 1 || len(b1.Variables) != 1 || len(b1.Jobs) != 1 {
		t.Fatalf("unexpected bundle counts: ns=%d quotas=%d vols=%d vars=%d jobs=%d",
			len(b1.Namespaces), len(b1.Quotas), len(b1.Volumes), len(b1.Variables), len(b1.Jobs))
	}
	if len(b1.Inventory) != 5 {
		t.Fatalf("expected 5 inventory items, got %d", len(b1.Inventory))
	}
	wantWaves := map[string]int{
		"Namespace/global/prod":        -2,
		"Quota/global/prod-quota":      -1,
		"Volume/prod/pgdata":           0,
		"Variable/prod/nomad/jobs/api": 1,
		"Job/prod/api":                 2,
	}
	if !maps.Equal(b1.Waves, wantWaves) {
		t.Fatalf("resolved sync waves = %v, want %v", b1.Waves, wantWaves)
	}
	if err := os.Rename(filepath.Join(dir, "05-api.nomad.hcl"), filepath.Join(dir, "renamed.nomad.hcl")); err != nil {
		t.Fatal(err)
	}

	b2, err := manifest.LoadDir(dir, manifest.LoaderOptions{DefaultNamespace: "prod"})
	if err != nil {
		t.Fatalf("LoadDir second pass: %v", err)
	}
	if !maps.Equal(b2.Waves, wantWaves) {
		t.Fatalf("renaming a manifest changed its wave: %v", b2.Waves)
	}
	if b1.Digest != b2.Digest || b1.Digest == "" {
		t.Fatalf("expected deterministic bundle digest, got %q vs %q", b1.Digest, b2.Digest)
	}
}

func TestNomadParserReceivesOnlyDeclaredVariables(t *testing.T) {
	dir := t.TempDir()
	job := `variable "image" { type = string }
job "example" {
  group "web" {
    network {
      mode = "bridge"
    }
    task "web" {
      driver = "docker"
      config {
        image = var.image
      }
    }
  }
}`
	if err := os.WriteFile(filepath.Join(dir, "example.nomad.hcl"), []byte(job), 0600); err != nil {
		t.Fatal(err)
	}
	bundle, err := manifest.LoadDir(dir, manifest.LoaderOptions{
		DefaultNamespace: "regional",
		DefaultRegion:    "west",
		Variables:        map[string]string{"image": "example:west", "shared_with_other_manifests": "unused"},
		JobParserWithVariables: func(req *api.JobsParseRequest) (*api.Job, error) {
			if req.JobHCL != job || req.Variables != "image = \"example:west\"\n" || req.Canonicalize {
				t.Errorf("unexpected parse request: %+v", req)
			}
			id := "example"
			return &api.Job{ID: &id}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	parsed := bundle.Jobs[0].Job
	if *parsed.Namespace != "regional" || *parsed.Region != "west" {
		t.Fatalf("wrong destination: %s/%s", *parsed.Region, *parsed.Namespace)
	}
}

func TestServerParsedJobInheritsApplicationNamespace(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "web.nomad.hcl"), []byte("job \"web\" {\n update {}\n}"), 0600); err != nil {
		t.Fatal(err)
	}
	bundle, err := manifest.LoadDir(dir, manifest.LoaderOptions{
		DefaultNamespace: "workloads",
		JobParser: func(_ string, canonicalize bool) (*api.Job, error) {
			if canonicalize {
				t.Fatal("Nomad canonicalization would override the application namespace")
			}
			return &api.Job{ID: new("web")}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(bundle.Jobs) != 1 || bundle.Jobs[0].Job.Namespace == nil || *bundle.Jobs[0].Job.Namespace != "workloads" {
		t.Fatalf("unexpected job namespace: %+v", bundle.Jobs)
	}
}
