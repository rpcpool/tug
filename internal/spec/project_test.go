package spec

import (
	"os"
	"path/filepath"
	"testing"
)

func TestProjectPolicy(t *testing.T) {
	path := filepath.Join(t.TempDir(), "projects.hcl")
	const source = "https://example.com/frontend.git"
	err := os.WriteFile(path, []byte(`
project "default" {
  sources = ["https://example.com/frontend.git"]
  kinds = ["Job", "Variable"]
  view_groups = ["readers"]
  sync_groups = ["deployers"]
  public_read = true

  destination {
    region = "east"
    namespace = "frontend"
  }

  destination {
    region = "west"
    namespace = "preview"
  }
}
`), 0o600)
	if err != nil {
		t.Fatal(err)
	}
	policy, err := LoadProjects(path)
	if err != nil {
		t.Fatal(err)
	}
	if !policy.CanAnonymousView("default") || policy.CanAnonymousView("unknown") {
		t.Fatal("anonymous project visibility did not honor public_read")
	}
	app := Application{
		Name:        "frontend",
		Source:      Source{RepoURL: source},
		Destination: Destination{Region: "east", Namespace: "frontend"},
	}
	if err := policy.ValidateApplication(app); err != nil {
		t.Fatal(err)
	}
	if err := policy.ValidateResource(app, "Job", "west", "preview"); err != nil {
		t.Fatal(err)
	}
	if err := policy.ValidateResource(app, "Job", "east", "preview"); err == nil {
		t.Fatal("a region and namespace from different destinations were allowed")
	}
	if err := policy.ValidateResource(app, "Quota", "east", "frontend"); err == nil {
		t.Fatal("an unlisted kind was allowed")
	}

	app.Source.RepoURL = "https://example.com/other.git"
	if err := policy.ValidateApplication(app); err == nil {
		t.Fatal("an unlisted source was allowed")
	}
	app.Source.RepoURL = source
	app.Project = "unknown"
	if err := policy.ValidateApplication(app); err == nil {
		t.Fatal("an unknown project was allowed")
	}

	for _, test := range []struct {
		project string
		groups  []string
		view    bool
		sync    bool
	}{
		{"", nil, false, false},
		{"default", []string{"readers"}, true, false},
		{"default", []string{"deployers"}, true, true},
		{"unknown", []string{"deployers"}, false, false},
	} {
		if policy.Allows(test.project, ActionView, test.groups) != test.view || policy.Allows(test.project, ActionSync, test.groups) != test.sync {
			t.Errorf("unexpected access for project %q, groups %v", test.project, test.groups)
		}
	}
}

func TestProjectPolicyEmptyConfig(t *testing.T) {
	app := Application{Name: "example"}
	policy, err := LoadProjects("")
	if err != nil || policy.Configured() || policy.ValidateApplication(app) != nil || !policy.Allows("default", ActionView, nil) {
		t.Fatalf("unset policy should preserve legacy behavior: %v", err)
	}

	path := filepath.Join(t.TempDir(), "projects.yaml")
	if err := os.WriteFile(path, []byte("projects: []\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	policy, err = LoadProjects(path)
	if err != nil || !policy.Configured() || policy.ValidateApplication(app) == nil || policy.Allows("default", ActionView, nil) {
		t.Fatalf("explicitly empty policy should deny access: %v", err)
	}
}

func TestProjectRoleActionMatrix(t *testing.T) {
	path := filepath.Join(t.TempDir(), "policy.hcl")
	if err := os.WriteFile(path, []byte(`
project "shop" {
  public_read = true
  role "release" {
    actions = ["view", "sync", "rollout"]
  }
  role "review" {
    actions = ["audit_read", "rollback"]
  }
  role "orphan-maintenance" {
    actions = ["orphan_retain"]
  }
  role_binding "release" {
    groups = ["release-team"]
  }
  role_binding "review" {
    groups = ["review-team"]
  }
  role_binding "orphan-maintenance" {
    groups = ["release-team"]
  }
}
project "other" {
  role "release" {
    actions = ["view", "sync"]
  }
  role_binding "release" {
    groups = ["other-team"]
  }
  view_groups = ["legacy-viewers"]
  sync_groups = ["legacy-deployers"]
}
`), 0o600); err != nil {
		t.Fatal(err)
	}
	policy, err := LoadProjects(path)
	if err != nil {
		t.Fatal(err)
	}
	actions := []ProjectAction{ActionView, ActionSync, ActionRollback, ActionRollout, ActionOrphanRetain, ActionOrphanDelete, ActionAuditRead}
	for _, test := range []struct {
		project, group string
		want           [7]bool
	}{
		{"shop", "release-team", [7]bool{true, true, false, true, true, false, false}},
		{"shop", "review-team", [7]bool{false, false, true, false, false, false, true}},
		{"shop", "", [7]bool{}},
		{"shop", "other-team", [7]bool{}},
		{"other", "release-team", [7]bool{}},
		{"other", "other-team", [7]bool{true, true, false, false, false, false, false}},
		{"other", "legacy-viewers", [7]bool{true, false, false, false, false, false, true}},
		{"other", "legacy-deployers", [7]bool{true, true, true, true, true, true, true}},
		{"missing", "legacy-deployers", [7]bool{}},
	} {
		for i, action := range actions {
			if allowed := policy.Allows(test.project, action, []string{test.group}); allowed != test.want[i] {
				t.Errorf("%s / %s / %s = %t, want %t", test.project, test.group, action, allowed, test.want[i])
			}
		}
	}
	if !policy.AllowsAny(ActionAuditRead, []string{"review-team"}) || policy.AllowsAny(ActionAuditRead, []string{"release-team"}) {
		t.Fatal("audit access did not follow explicit grants")
	}
	if !policy.CanAnonymousView("shop") || policy.CanAnonymousView("other") {
		t.Fatal("anonymous status visibility did not follow public_read")
	}
}

func TestProjectRoleBindingsInYAMLAndJSON(t *testing.T) {
	for ext, body := range map[string]string{
		"yaml": "projects:\n- name: test\n  roles:\n  - name: viewer\n    actions: [view]\n  role_bindings:\n  - role: viewer\n    groups: [team]\n",
		"json": `{"projects":[{"name":"test","roles":[{"name":"viewer","actions":["view"]}],"role_bindings":[{"role":"viewer","groups":["team"]}]}]}`,
	} {
		t.Run(ext, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "policy."+ext)
			if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
				t.Fatal(err)
			}
			policy, err := LoadProjects(path)
			if err != nil || !policy.Allows("test", ActionView, []string{"team"}) || policy.Allows("test", ActionSync, []string{"team"}) {
				t.Fatalf("unexpected policy: %v", err)
			}
		})
	}
}

func TestRejectInvalidProjectRoleDefinitions(t *testing.T) {
	for name, body := range map[string]string{
		"unknown action": `role "operator" { actions = ["all"] }`,
		"undefined role": `role_binding "operator" { groups = ["team"] }`,
		"empty groups":   "role \"operator\" { actions = [\"view\"] }\nrole_binding \"operator\" { groups = [] }",
		"duplicate role": "role \"operator\" { actions = [\"view\"] }\nrole \"operator\" { actions = [\"sync\"] }",
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "policy.hcl")
			if err := os.WriteFile(path, []byte("project \"test\" {\n"+body+"\n}"), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadProjects(path); err == nil {
				t.Fatal("expected invalid policy to be rejected")
			}
		})
	}
}
