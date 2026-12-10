package admission

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/nomad/api"
)

func parseConfig(t *testing.T, raw string) Config {
	t.Helper()
	config, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return config
}

func TestApplyMutationsInOrderToMatchingGroup(t *testing.T) {
	config := parseConfig(t, `{"mutations":[
		{"match":{"project":"team","namespace":"prod","job":"web","group":"api"},"patch":[
			{"op":"replace","path":"/Count","value":2},
			{"op":"add","path":"/Tasks/-","value":{"Name":"log-shipper","Driver":"docker","Config":{"image":"example.com/log-shipper:v1"}}},
			{"op":"add","path":"/Meta","value":{"logging/config":"first"}}
		]},
		{"match":{"group":"api"},"patch":[
			{"op":"test","path":"/Count","value":2},
			{"op":"replace","path":"/Meta/logging~1config","value":"second"}
		]}
	]}`)
	group := &api.TaskGroup{Name: new("api"), Count: new(1), Tasks: []*api.Task{
		{Name: "api", Driver: "exec", ShutdownDelay: 5 * time.Second, Config: map[string]any{"large": json.Number("9007199254740993")}},
	}}
	other := &api.TaskGroup{Name: new("other"), Count: new(1)}
	job := &api.Job{ID: new("web"), TaskGroups: []*api.TaskGroup{nil, group, other}}
	if err := config.Apply(Context{Project: "team", Namespace: "prod"}, job); err != nil {
		t.Fatal(err)
	}
	patched := job.TaskGroups[1]
	if *patched.Count != 2 || patched.Meta["logging/config"] != "second" || len(patched.Tasks) != 2 {
		t.Fatalf("unexpected patched group: %+v", patched)
	}
	if task := patched.Tasks[1]; task.Name != "log-shipper" || task.Config["image"] != "example.com/log-shipper:v1" {
		t.Fatalf("unexpected injected task: %+v", task)
	}
	if patched.Tasks[0].Config["large"] != json.Number("9007199254740993") {
		t.Fatalf("driver configuration lost precision: %+v", patched.Tasks[0].Config)
	}
	if patched.Tasks[0].ShutdownDelay != 5*time.Second {
		t.Fatalf("task duration changed: %s", patched.Tasks[0].ShutdownDelay)
	}
	if job.TaskGroups[2] != other || *group.Count != 1 || len(group.Tasks) != 1 {
		t.Fatal("mutation changed an unmatched group or modified the input group in place")
	}
}

func TestMatchRequiresExactSelectors(t *testing.T) {
	match := Match{Project: "team", Namespace: "prod", Job: "web", Group: "api"}
	for _, test := range []struct {
		context Context
		job     *api.Job
		group   *api.TaskGroup
		want    bool
	}{
		{Context{"team", "prod"}, &api.Job{ID: new("web")}, &api.TaskGroup{Name: new("api")}, true},
		{Context{"other", "prod"}, &api.Job{ID: new("web")}, &api.TaskGroup{Name: new("api")}, false},
		{Context{"team", "test"}, &api.Job{ID: new("web")}, &api.TaskGroup{Name: new("api")}, false},
		{Context{"team", "prod"}, &api.Job{ID: new("web-other")}, &api.TaskGroup{Name: new("api")}, false},
		{Context{"team", "prod"}, &api.Job{ID: new("web")}, &api.TaskGroup{Name: new("api-other")}, false},
		{Context{"team", "prod"}, nil, &api.TaskGroup{Name: new("api")}, false},
		{Context{"team", "prod"}, &api.Job{ID: new("web")}, nil, false},
	} {
		if got := match.Matches(test.context, test.job, test.group); got != test.want {
			t.Errorf("Matches(%+v, %+v, %+v) = %v, want %v", test.context, test.job, test.group, got, test.want)
		}
	}
}

func TestFailedMutationLeavesJobUntouched(t *testing.T) {
	for _, test := range []struct {
		name string
		op   string
		want string
	}{
		{"rename", `{"op":"replace","path":"/Name","value":"renamed"}`, "preserve the task group name"},
		{"missing path", `{"op":"replace","path":"/Missing","value":5}`, "missing key"},
		{"invalid field", `{"op":"add","path":"/count","value":5}`, "unknown field"},
		{"invalid value type", `{"op":"replace","path":"/Count","value":"bad"}`, "decode patched task group"},
		{"nonstandard array index", `{"op":"remove","path":"/Tasks/-1"}`, "invalid index"},
	} {
		t.Run(test.name, func(t *testing.T) {
			config := parseConfig(t, `{"mutations":[
				{"patch":[{"op":"replace","path":"/Count","value":2}]},
				{"match":{"group":"b"},"patch":[`+test.op+`]}
			]}`)
			first := &api.TaskGroup{Name: new("a"), Count: new(1)}
			second := &api.TaskGroup{Name: new("b"), Count: new(1), Tasks: []*api.Task{{Name: "task"}}}
			job := &api.Job{ID: new("example"), TaskGroups: []*api.TaskGroup{first, second}}
			err := config.Apply(Context{}, job)
			if err == nil || !strings.Contains(err.Error(), test.want) || !strings.Contains(err.Error(), `group "b"`) {
				t.Fatalf("expected error containing %q for group b, got %v", test.want, err)
			}
			if job.TaskGroups[0] != first || job.TaskGroups[1] != second || *first.Count != 1 || *second.Count != 1 {
				t.Fatal("failed patch changed the job")
			}
		})
	}
}

func TestParseRejectsInvalidMutations(t *testing.T) {
	for _, raw := range []string{
		"",
		`null`,
		`[]`,
		`{"mutation":[]}`,
		`{"mutations":[{"match":{"namespaces":"prod"},"patch":[]}]}`,
		`{"mutations":[{}]}`,
		`{"mutations":[{"patch":null}]}`,
		`{"mutations":[{"patch":[{"op":"unknown","path":"/Count"}]}]}`,
		`{"mutations":[{"patch":[{"op":"remove","path":"Count"}]}]}`,
		`{"mutations":[{"patch":[{"op":"remove","path":"/Meta/key~2"}]}]}`,
		`{"mutations":[{"patch":[{"op":"move","path":"/Count","from":"Tasks"}]}]}`,
		`{"mutations":[{"patch":[{"op":"replace","path":"/Count"}]}]}`,
		`{"mutations":[{"patch":[{"op":"test","path":"/Count"}]}]}`,
		`{"mutations":[{"patch":[{"op":"test","path":"/Count","path":"/Meta","value":null}]}]}`,
	} {
		if _, err := Parse(raw); err == nil {
			t.Errorf("expected error parsing %s", raw)
		}
	}
}

func TestApplyEmptyPatchLeavesTaskGroupUntouched(t *testing.T) {
	config := parseConfig(t, `{"mutations":[{"patch":[]}]}`)
	group := &api.TaskGroup{Name: new("api")}
	job := &api.Job{TaskGroups: []*api.TaskGroup{group}}
	if err := config.Apply(Context{}, job); err != nil {
		t.Fatal(err)
	}
	if job.TaskGroups[0] != group {
		t.Fatal("empty patch updated the group")
	}
}

func TestDigestReflectsOrderedMutations(t *testing.T) {
	if (Config{}).Digest() != "" || parseConfig(t, "{}").Digest() != "" {
		t.Fatal("disabled configuration must have an empty digest")
	}
	first := `{"patch":[{"op":"add","path":"/Meta","value":{"a":"x","b":"y"}}]}`
	second := `{"patch":[{"op":"replace","path":"/Count","value":2}]}`
	a := parseConfig(t, `{"mutations":[`+first+`,`+second+`]}`)
	b := parseConfig(t, `{"mutations": [`+strings.ReplaceAll(first, `"a":"x","b":"y"`, `"b":"y", "a":"x"`)+`,`+second+`]}`)
	c := parseConfig(t, `{"mutations":[`+second+`,`+first+`]}`)
	if a.Digest() == "" || a.Digest() != b.Digest() || a.Digest() == c.Digest() {
		t.Fatalf("digests must be stable across whitespace and field order, and sensitive to rule order: %q %q %q", a.Digest(), b.Digest(), c.Digest())
	}
}
