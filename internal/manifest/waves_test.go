package manifest_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/rpcpool/triton/internal/manifest"
)

func TestLoadDirRejectsInvalidWaveMappings(t *testing.T) {
	const job = `job "web" { datacenters = ["dc1"] }`
	const hook = `
job "migrate" {
  type = "batch"
  group "migrate" {}
}
`
	tests := []struct {
		name       string
		config     string
		duplicates bool
		wantError  string
	}{
		{
			name: "unknown resource", config: `waves = { "Job/default/missing" = 1 }`,
			wantError: `unknown sync wave resource "Job/default/missing"`,
		},
		{
			name: "deploy hook", config: `waves = { "Job/default/migrate" = 1 }`,
			wantError: "refers to a deploy hook",
		},
		{
			name: "repeated mapping", config: `waves = { "Job/default/web" = 1, "Job/default/web" = 2 }`,
			wantError: `duplicate sync wave key "Job/default/web"`,
		},
		{
			name: "ambiguous manifest resource", config: `waves = { "Job/default/web" = 1 }`,
			duplicates: true, wantError: `duplicate manifest resource "Job/default/web"`,
		},
		{
			name: "fractional wave", config: `waves = { "Job/default/web" = 1.25 }`,
			wantError: "must be an integer",
		},
		{
			name: "string wave", config: `waves = { "Job/default/web" = "1" }`,
			wantError: "must be an integer",
		},
		{
			name: "overflow index", config: `waves = { "Job/default/web" = 9223372036854775808 }`,
			wantError: "must be an integer in range",
		},
		{
			name: "missing wave map", config: `wave = { "Job/default/web" = 1 }`,
			wantError: "decode sync waves",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			files := map[string]string{
				"waves.hcl": tc.config, "web.nomad.hcl": job, "pre-sync-migrate.nomad.hcl": hook,
			}
			if tc.duplicates {
				files["another.nomad.hcl"] = job
			}
			for name, content := range files {
				if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0600); err != nil {
					t.Fatal(err)
				}
			}
			bundle, err := manifest.LoadDir(dir, manifest.LoaderOptions{})
			if err == nil || !strings.Contains(err.Error(), tc.wantError) || bundle != nil {
				t.Fatalf("LoadDir returned bundle=%+v error=%v, want %q", bundle, err, tc.wantError)
			}
		})
	}
}
