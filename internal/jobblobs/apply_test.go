package jobblobs

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/hashicorp/nomad/api"
)

var verifierImage = "registry.example.com/sigstore/cosign@sha256:" + strings.Repeat("a", 64)

const exactSigner = `{"certificate_identity":"https://example.com/build@main","certificate_oidc_issuer":"https://issuer.example.com"}`

func testConfig(t *testing.T) Config {
	t.Helper()
	config, err := Parse(fmt.Sprintf(`{"image":%q,"signers":{"release":%s}}`, verifierImage, exactSigner))
	if err != nil {
		t.Fatal(err)
	}
	return config
}

func TestParseConfig(t *testing.T) {
	config := testConfig(t)
	reordered, err := Parse(fmt.Sprintf(`{ "signers": {"release":{"certificate_oidc_issuer":"https://issuer.example.com","certificate_identity":"https://example.com/build@main"}}, "image": %q}`, verifierImage))
	if err != nil {
		t.Fatal(err)
	}
	if config.Digest() == "" || config.Digest() != reordered.Digest() {
		t.Fatal("equivalent binary verification configs should have the same nonempty digest")
	}
	pattern, err := Parse(fmt.Sprintf(`{"image":%q,"signers":{"release":{"certificate_identity_regexp":"^https://example.com/build@main$","certificate_oidc_issuer":"https://issuer.example.com"}}}`, verifierImage))
	if err != nil {
		t.Fatal(err)
	}
	if config.Digest() == pattern.Digest() {
		t.Error("changed trust config should have a different digest")
	}
	if args := pattern.signers["release"].args(testRequest()); !slices.Contains(args, "--certificate-identity-regexp=^https://example.com/build@main$") {
		t.Errorf("unexpected regular expression arguments %q", args)
	}
	if empty, err := Parse(""); err != nil || empty.Digest() != "" {
		t.Errorf("empty config should remain disabled: %q, %v", empty.Digest(), err)
	}

	for _, raw := range []string{
		"null",
		fmt.Sprintf(`{"image":%q,"signers":{}}`, verifierImage),
		fmt.Sprintf(`{"image":"sigstore/cosign@sha256:%s","signers":{"release":%s}}`, strings.Repeat("a", 64), exactSigner),
		fmt.Sprintf(`{"image":"registry.example.com/sigstore/cosign:latest","signers":{"release":%s}}`, exactSigner),
		fmt.Sprintf(`{"image":%q,"signers":{"release":{"certificate_identity":"someone","certificate_identity_regexp":".*","certificate_oidc_issuer":"https://issuer.example.com"}}}`, verifierImage),
		fmt.Sprintf(`{"image":%q,"signers":{"release":{"certificate_identity_regexp":"[","certificate_oidc_issuer":"https://issuer.example.com"}}}`, verifierImage),
		fmt.Sprintf(`{"image":%q,"signers":{"release":{"certificate_identity":"someone","certificate_oidc_issuer":"http://issuer.example.com"}}}`, verifierImage),
		fmt.Sprintf(`{"image":%q,"signers":{"release":%s},"extra":true}`, verifierImage, exactSigner),
	} {
		if _, err := Parse(raw); err == nil {
			t.Errorf("invalid config accepted: %s", raw)
		}
	}
}

func testRequest() request {
	return request{
		Group: "main", Task: "app", BinaryPath: "local/bin/app", BundlePath: "local/app.bundle",
		SHA256: strings.Repeat("b", 64), Signer: "release",
	}
}

func testJob(t *testing.T, requests ...request) *api.Job {
	t.Helper()
	optIn, err := json.Marshal(requests)
	if err != nil {
		t.Fatal(err)
	}
	r := testRequest()
	return &api.Job{Meta: map[string]string{MetadataKey: string(optIn)}, TaskGroups: []*api.TaskGroup{{
		Name: new(r.Group),
		Tasks: []*api.Task{{
			Name:   r.Task,
			Driver: "exec",
			Config: map[string]any{"command": "./" + r.BinaryPath, "args": []any{"--version", "one; two"}, "work_dir": "/alloc"},
			Artifacts: []*api.TaskArtifact{
				{GetterSource: new("https://example.com/releases/app"), GetterMode: new("file"), RelativeDest: new(r.BinaryPath)},
				{GetterSource: new("https://example.com/releases/app.bundle"), GetterMode: new("file"), RelativeDest: new(r.BundlePath), Chown: true},
				{GetterSource: new("https://example.com/releases/config"), GetterMode: new("file"), RelativeDest: new("local/config")},
			},
		}},
	}}}
}

func TestApplyInsertsVerificationAndPreservesTask(t *testing.T) {
	config := testConfig(t)
	r := testRequest()
	job := testJob(t, r)
	group := job.TaskGroups[0]
	original := group.Tasks[0]
	if err := config.Apply(job); err != nil {
		t.Fatal(err)
	}
	if len(group.Tasks) != 2 {
		t.Fatalf("got %d tasks, want 2", len(group.Tasks))
	}
	main, verifier := group.Tasks[0], group.Tasks[1]
	checksum := "sha256:" + r.SHA256
	wantMainArgs := []string{"-ec", checksumGuard, "tug-verify", r.SHA256, "/" + r.BinaryPath, "--version", "one; two"}
	wantVerifierArgs := []string{"verify-blob", "--bundle=/" + r.BundlePath, "--certificate-identity=https://example.com/build@main", "--certificate-oidc-issuer=https://issuer.example.com", "--", "/" + r.BinaryPath}
	if main.Name != original.Name || main.Driver != "exec" || main.User != "nobody" || main.Config["work_dir"] != "/alloc" ||
		main.Config["command"] != "../bin/sh" || !reflect.DeepEqual(main.Config["args"], wantMainArgs) {
		t.Errorf("unexpected main task: %#v", main)
	}
	if verifier.Name != verificationTaskName(r.Task) || verifier.Driver != "docker" || verifier.Lifecycle == nil ||
		verifier.Lifecycle.Hook != api.TaskLifecycleHookPrestart || verifier.Lifecycle.Sidecar ||
		verifier.Config["image"] != verifierImage || !reflect.DeepEqual(verifier.Config["args"], wantVerifierArgs) {
		t.Errorf("unexpected verification task: %#v", verifier)
	}
	if len(main.Artifacts) != 3 || len(verifier.Artifacts) != 2 {
		t.Fatalf("expected workload artifacts to remain and only two verifier downloads")
	}
	if main.Artifacts[0].GetterOptions["checksum"] != checksum || verifier.Artifacts[0].GetterOptions["checksum"] != checksum ||
		!main.Artifacts[0].Chown || verifier.Artifacts[0].Chown || verifier.Artifacts[1].Chown ||
		!reflect.DeepEqual(main.Artifacts[0].GetterSource, verifier.Artifacts[0].GetterSource) ||
		!reflect.DeepEqual(main.Artifacts[1].GetterSource, verifier.Artifacts[1].GetterSource) ||
		main.Artifacts[2] != original.Artifacts[2] {
		t.Error("artifact download definitions were not preserved with the same binary checksum")
	}
	if original.Config["command"] != "./"+r.BinaryPath || original.Artifacts[0].GetterOptions != nil {
		t.Error("changed references from the original task")
	}
	second := testJob(t, r)
	if err := config.Apply(second); err != nil || !reflect.DeepEqual(job, second) {
		t.Fatalf("job rendering is not deterministic: %v", err)
	}
}

func TestApplyRejectsConflictsWithoutChangingJob(t *testing.T) {
	config := testConfig(t)
	for _, tc := range []struct {
		name string
		edit func(*api.Job, *request)
	}{
		{"unsafe path", func(_ *api.Job, r *request) { r.BinaryPath = "local/../app" }},
		{"interpolated path", func(_ *api.Job, r *request) { r.BinaryPath = "local/${NOMAD_TASK_NAME}" }},
		{"overlapping files", func(_ *api.Job, r *request) { r.BundlePath = r.BinaryPath + "/nested" }},
		{"unknown signer", func(_ *api.Job, r *request) { r.Signer = "unknown" }},
		{"unknown group", func(_ *api.Job, r *request) { r.Group = "other" }},
		{"unknown task", func(_ *api.Job, r *request) { r.Task = "other" }},
		{"invalid digest", func(_ *api.Job, r *request) { r.SHA256 = "123" }},
		{"lifecycle", func(job *api.Job, _ *request) {
			job.TaskGroups[0].Tasks[0].Lifecycle = &api.TaskLifecycle{Hook: api.TaskLifecycleHookPrestart}
		}},
		{"driver", func(job *api.Job, _ *request) { job.TaskGroups[0].Tasks[0].Driver = "raw_exec" }},
		{"different command", func(job *api.Job, _ *request) { job.TaskGroups[0].Tasks[0].Config["command"] = "/bin/sh" }},
		{"non-string command argument", func(job *api.Job, _ *request) { job.TaskGroups[0].Tasks[0].Config["args"] = []any{1} }},
		{"wrong mode", func(job *api.Job, _ *request) { job.TaskGroups[0].Tasks[0].Artifacts[0].GetterMode = new("any") }},
		{"conflicting options checksum", func(job *api.Job, _ *request) {
			job.TaskGroups[0].Tasks[0].Artifacts[0].GetterOptions = map[string]string{"checksum": "sha256:" + strings.Repeat("c", 64)}
		}},
		{"conflicting URL checksum", func(job *api.Job, _ *request) {
			job.TaskGroups[0].Tasks[0].Artifacts[0].GetterSource = new("https://example.com/app?checksum=sha256:" + strings.Repeat("c", 64))
		}},
		{"interpolated header", func(job *api.Job, _ *request) {
			job.TaskGroups[0].Tasks[0].Artifacts[0].GetterHeaders = map[string]string{"X-Task": "${NOMAD_TASK_NAME}"}
		}},
		{"generated name collision", func(job *api.Job, r *request) {
			group := job.TaskGroups[0]
			group.Tasks = append(group.Tasks, &api.Task{Name: verificationTaskName(r.Task)})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := testRequest()
			job := testJob(t, r)
			tc.edit(job, &r)
			setRequests(t, job, r)
			expectUnchangedRejection(t, config, job)
		})
	}
	t.Run("duplicate after successful staging", func(t *testing.T) {
		r := testRequest()
		job := testJob(t, r, r)
		expectUnchangedRejection(t, config, job)
	})
	t.Run("opt in before config is enabled", func(t *testing.T) {
		expectUnchangedRejection(t, Config{}, testJob(t, testRequest()))
	})
	t.Run("unknown request field", func(t *testing.T) {
		job := testJob(t, testRequest())
		job.Meta[MetadataKey] = `[{"unexpected":true}]`
		expectUnchangedRejection(t, config, job)
	})
}

func setRequests(t *testing.T, job *api.Job, requests ...request) {
	t.Helper()
	meta, err := json.Marshal(requests)
	if err != nil {
		t.Fatal(err)
	}
	job.Meta[MetadataKey] = string(meta)
}

func expectUnchangedRejection(t *testing.T, config Config, job *api.Job) {
	t.Helper()
	before, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if err := config.Apply(job); err == nil {
		t.Fatal("invalid request accepted")
	}
	after, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Fatal("rejected request changed the job")
	}
}

func TestApplyDoesNotChangeJobsWithoutRequests(t *testing.T) {
	job := testJob(t, testRequest())
	delete(job.Meta, MetadataKey)
	original := job.TaskGroups[0].Tasks[0]
	for _, config := range []Config{testConfig(t), {}} {
		if err := config.Apply(job); err != nil || len(job.TaskGroups[0].Tasks) != 1 || job.TaskGroups[0].Tasks[0] != original {
			t.Errorf("job without opt-in changed or failed: %v", err)
		}
	}
}
