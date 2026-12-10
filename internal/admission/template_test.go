package admission

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"

	"github.com/hashicorp/nomad/api"
)

func quoteTemplate(t *testing.T, source string) string {
	t.Helper()
	raw, err := json.Marshal(source)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestApplyPatchTemplateUsesMetadataAndCurrentGroup(t *testing.T) {
	const source = `
		{{- $request := fromJSON (index .Job.Meta "test.request") -}}
		{{- if not (regexMatch "^team-" .Context.Project) -}}
			{{- fail "unexpected project" -}}
		{{- end -}}
		[
			{"op":"test","path":"/Count","value":{{json .Group.Count}}},
			{"op":"replace","path":"/Count","value":{{json $request.count}}},
			{"op":"add","path":"/Meta","value":{{json $request.meta}}},
			{"op":"add","path":"/Meta/original_count","value":{{json (printf "%s" (index .Job.TaskGroups 0).Count)}}},
			{"op":"add","path":"/Meta/namespace","value":{{json .Context.Namespace}}},
			{"op":"add","path":"/Tasks/0/Config/exact","value":{{json (index .Group.Tasks 0).Config.large}}},
			{"op":"add","path":"/Meta/task_digest","value":{{json (sha256sum (index .Group.Tasks 0).Name)}}}
		]
	`
	config := parseConfig(t, `{"mutations":[
		{"match":{"group":"target"},"patch":[{"op":"replace","path":"/Count","value":2}]},
		{"match":{"job_meta_keys":["test.request","test.enabled"],"group":"target"},"patch_template":`+quoteTemplate(t, source)+`},
		{"match":{"group":"target"},"patch":[{"op":"test","path":"/Count","value":3}]}
	]}`)
	group := &api.TaskGroup{Name: new("target"), Count: new(1), Tasks: []*api.Task{
		{Name: "task", Config: map[string]any{"large": json.Number("9007199254740993")}},
	}}
	other := &api.TaskGroup{Name: new("other"), Count: new(1)}
	job := &api.Job{ID: new("example"), Meta: map[string]string{
		"test.request": `{"count":3,"meta":{"message":"quoted \"text\"\nnext line"}}`,
		"test.enabled": "",
	}, TaskGroups: []*api.TaskGroup{group, other}}
	if err := config.Apply(Context{Project: "team-demo", Namespace: "apps"}, job); err != nil {
		t.Fatal(err)
	}
	updated := job.TaskGroups[0]
	taskDigest := sha256.Sum256([]byte("task"))
	if *updated.Count != 3 || updated.Meta["message"] != "quoted \"text\"\nnext line" ||
		updated.Meta["namespace"] != "apps" || updated.Meta["original_count"] != "1" ||
		updated.Meta["task_digest"] != hex.EncodeToString(taskDigest[:]) ||
		updated.Tasks[0].Config["exact"] != json.Number("9007199254740993") {
		t.Fatalf("unexpected rendered group: %+v, task config: %+v", updated, updated.Tasks[0].Config)
	}
	if job.TaskGroups[1] != other || *group.Count != 1 {
		t.Fatal("template mutated the source group or an unmatched group")
	}
}

func TestMatchJobMetaKeys(t *testing.T) {
	match := Match{JobMetaKeys: []string{"one", "two"}}
	group := &api.TaskGroup{Name: new("main")}
	if match.Matches(Context{}, &api.Job{Meta: map[string]string{"one": "yes"}}, group) {
		t.Fatal("matched a job with only one required metadata key")
	}
	if !match.Matches(Context{}, &api.Job{Meta: map[string]string{"one": "yes", "two": ""}}, group) {
		t.Fatal("must match by key presence regardless of the value")
	}
}

func TestApplyPatchTemplateFailsAtomically(t *testing.T) {
	badPatches := []struct {
		name string
		body string
		want string
	}{
		{"explicit failure", `{{fail "invalid request"}}`, "invalid request"},
		{"missing key", `{{.Group.Missing}}`, "map has no entry"},
		{"malformed helper JSON", `{{json (fromJSON "[] []")}}`, "one valid JSON value"},
		{"duplicate helper JSON", `{{json (fromJSON "{\"x\":1,\"x\":2}")}}`, "unique keys"},
		{"invalid regex", `{{regexMatch "[" "test"}}`, "error calling regexMatch"},
		{"too large", `{{printf "%1048577s" ""}}`, "exceeds 1 MiB"},
		{"invalid patch JSON", `[] []`, "one valid JSON value"},
		{"duplicate patch field", `[{"op":"remove","path":"/Count","path":"/Tasks"}]`, "unique keys"},
		{"wrong patch type", `{}`, "patch must be an array"},
		{"invalid pointer", `[{"op":"remove","path":"Count"}]`, "JSON Pointer"},
		{"renamed group", `[{"op":"replace","path":"/Name","value":"elsewhere"}]`, "preserve the task group name"},
	}
	for _, tc := range badPatches {
		t.Run(tc.name, func(t *testing.T) {
			config := parseConfig(t, `{"mutations":[
				{"patch":[{"op":"replace","path":"/Count","value":2}]},
				{"match":{"group":"b"},"patch_template":`+quoteTemplate(t, tc.body)+`}
			]}`)
			first := &api.TaskGroup{Name: new("a"), Count: new(1)}
			second := &api.TaskGroup{Name: new("b"), Count: new(1)}
			job := &api.Job{ID: new("example"), TaskGroups: []*api.TaskGroup{first, second}}
			err := config.Apply(Context{}, job)
			if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), `group "b"`) {
				t.Fatalf("expected failure mentioning %q for group b, got %v", tc.want, err)
			}
			if job.TaskGroups[0] != first || job.TaskGroups[1] != second || *first.Count != 1 || *second.Count != 1 {
				t.Fatal("a failed template changed the job")
			}
		})
	}
}

func TestParsePatchTemplateAndDigest(t *testing.T) {
	for _, rule := range []string{
		`{"patch":[],"patch_template":"[]"}`,
		`{"patch":[],"patch_template":null}`,
		`{"patch":null,"patch_template":"[]"}`,
		`{"patch_template":null}`,
		`{"patch_template":[]}`,
		`{"patch_template":" "}`,
		`{"patch_template":"{{"}`,
	} {
		if _, err := Parse(`{"mutations":[` + rule + `]}`); err == nil {
			t.Errorf("invalid patch template accepted: %s", rule)
		}
	}
	config := parseConfig(t, `{"mutations":[{"patch_template":"[]"}]}`)
	escaped := parseConfig(t, `{"mutations":[{"patch_template":"\u005b\u005d"}]}`)
	changed := parseConfig(t, `{"mutations":[{"patch_template":"{{\"[]\"}}"}]}`)
	if config.Digest() != escaped.Digest() || config.Digest() == changed.Digest() {
		t.Fatal("digest must follow the decoded source template")
	}
	group := &api.TaskGroup{Name: new("untouched")}
	job := &api.Job{TaskGroups: []*api.TaskGroup{group}}
	if err := config.Apply(Context{}, job); err != nil || job.TaskGroups[0] != group {
		t.Fatalf("empty rendered patch must leave the original task group as-is: %v", err)
	}
	oldDigest := sha256.Sum256([]byte(`{"mutations":[{"match":{},"patch":[]}]}`))
	literal := parseConfig(t, `{"mutations":[{"patch":[]}]}`)
	if literal.Digest() != hex.EncodeToString(oldDigest[:]) {
		t.Fatal("literal patch configuration changed digest")
	}
}
