package binaryverification

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/admission"
)

func TestVerificationTemplate(t *testing.T) {
	template, err := os.ReadFile("verify-binary.json.tmpl")
	if err != nil {
		t.Fatal(err)
	}
	templateJSON, err := json.Marshal(string(template))
	if err != nil {
		t.Fatal(err)
	}
	rules, err := admission.Parse(`{"mutations":[{"match":{"job_meta_keys":["tug.sigstore"]},"patch_template":` + string(templateJSON) + `}]}`)
	if err != nil {
		t.Fatal(err)
	}
	digest := strings.Repeat("a", 64)
	request := `[{
		"group":"main","task":"example","binary_path":"local/program",
		"bundle_path":"local/program.bundle","signer":"gitsign-release","sha256":"` + digest + `"
	}]`
	for _, tc := range []struct{ name, metadata, wantError string }{
		{name: "valid without args", metadata: request},
		{name: "malformed", metadata: `[]`, wantError: "nonempty JSON array"},
		{name: "unknown group", metadata: strings.Replace(request, `"main"`, `"missing"`, 1), wantError: "group does not exist"},
		{name: "unknown signer", metadata: strings.Replace(request, `"gitsign-release"`, `"untrusted"`, 1), wantError: "gitsign-release signer"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job := &api.Job{Meta: map[string]string{"tug.sigstore": tc.metadata}, TaskGroups: []*api.TaskGroup{{
				Name: new("main"), Tasks: []*api.Task{{
					Name: "example", Driver: "exec", Config: map[string]any{"command": "local/program"},
					Artifacts: []*api.TaskArtifact{
						{GetterSource: new("https://example.com/program"), GetterMode: new("file"), RelativeDest: new("local/program")},
						{GetterSource: new("https://example.com/program.bundle"), GetterMode: new("file"), RelativeDest: new("local/program.bundle")},
					},
				}},
			}}}
			err := rules.Apply(admission.Context{}, job)
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("expected error containing %q, got %v", tc.wantError, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			tasks := job.TaskGroups[0].Tasks
			if len(tasks) != 2 || tasks[0].Config["command"] != "../bin/sh" || !tasks[0].Artifacts[0].Chown || tasks[0].User != "nobody" {
				t.Fatalf("expected protected exec task and verifier, got %+v", tasks)
			}
			main, verifier := tasks[0], tasks[1]
			if verifier.Driver != "docker" || verifier.Lifecycle == nil || verifier.Lifecycle.Hook != api.TaskLifecycleHookPrestart || verifier.Lifecycle.Sidecar {
				t.Fatalf("expected blocking Docker verifier, got %+v", verifier)
			}
			for _, task := range []*api.Task{main, verifier} {
				if got := task.Artifacts[0].GetterOptions["checksum"]; got != "sha256:"+digest {
					t.Fatalf("task %s has unexpected checksum %q", task.Name, got)
				}
			}
		})
	}
}
