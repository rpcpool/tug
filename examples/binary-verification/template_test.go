package binaryverification

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/admission"
	"github.com/zclconf/go-cty/cty"
	"github.com/zclconf/go-cty/cty/function"
	"github.com/zclconf/go-cty/cty/function/stdlib"
	ctyjson "github.com/zclconf/go-cty/cty/json"
)

func TestVerificationTemplate(t *testing.T) {
	path := "../../modules/tug-controller/admission/verify-binary.json.tftpl"
	template, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var settings ctyjson.SimpleJSONValue
	const identityPattern = `\Qsource"}}{{fail "unexpected"}}\E`
	const exactIdentity = "https://example.com/gitsign"
	policy, err := json.Marshal(map[string]any{
		"image": "example.com/cosign/cosign@sha256:" + strings.Repeat("b", 64),
		"signers": map[string]any{
			"gitsign-release": map[string]any{
				"certificate_identity": exactIdentity, "certificate_identity_regexp": nil,
				"certificate_oidc_issuer": "https://oidc.example.com",
			},
			"release-pattern": map[string]any{
				"certificate_identity": nil, "certificate_identity_regexp": identityPattern,
				"certificate_oidc_issuer": "https://oidc.example.com",
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(policy, &settings); err != nil {
		t.Fatal(err)
	}
	expr, diags := hclsyntax.ParseTemplate(template, path, hcl.Pos{Line: 1, Column: 1})
	if diags.HasErrors() {
		t.Fatal(diags)
	}
	rendered, diags := expr.Value(&hcl.EvalContext{
		Variables: map[string]cty.Value{"settings": settings.Value},
		Functions: map[string]function.Function{"jsonencode": stdlib.JSONEncodeFunc},
	})
	if diags.HasErrors() {
		t.Fatal(diags)
	}
	templateJSON, err := json.Marshal(rendered.AsString())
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
	for _, tc := range []struct{ name, metadata, wantIdentity, wantError string }{
		{name: "valid without args", metadata: request, wantIdentity: "--certificate-identity=" + exactIdentity},
		{name: "regexp signer", metadata: strings.Replace(request, `"gitsign-release"`, `"release-pattern"`, 1), wantIdentity: "--certificate-identity-regexp=" + identityPattern},
		{name: "malformed", metadata: `[]`, wantError: "nonempty JSON array"},
		{name: "unknown group", metadata: strings.Replace(request, `"main"`, `"missing"`, 1), wantError: "group does not exist"},
		{name: "unknown signer", metadata: strings.Replace(request, `"gitsign-release"`, `"untrusted"`, 1), wantError: "requires a configured signer"},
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
			args, ok := verifier.Config["args"].([]any)
			if !ok || len(args) < 3 || args[2] != tc.wantIdentity {
				t.Fatalf("expected verifier args with %q, got %#v", tc.wantIdentity, verifier.Config["args"])
			}
			for _, task := range []*api.Task{main, verifier} {
				if got := task.Artifacts[0].GetterOptions["checksum"]; got != "sha256:"+digest {
					t.Fatalf("task %s has unexpected checksum %q", task.Name, got)
				}
			}
		})
	}
}
