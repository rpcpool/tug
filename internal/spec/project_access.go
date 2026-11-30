package spec

import (
	"fmt"
	"slices"
	"strings"
)

// ProjectAction is a permission on one project.
type ProjectAction string

const (
	ActionView         ProjectAction = "view"
	ActionSync         ProjectAction = "sync"
	ActionRollback     ProjectAction = "rollback"
	ActionRollout      ProjectAction = "rollout"
	ActionOrphanRetain ProjectAction = "orphan_retain"
	ActionOrphanDelete ProjectAction = "orphan_delete"
	ActionAuditRead    ProjectAction = "audit_read"
)

// ProjectRole names a set of permissions within one project.
type ProjectRole struct {
	Name    string          `hcl:"name,label" json:"name" yaml:"name"`
	Actions []ProjectAction `hcl:"actions" json:"actions" yaml:"actions"`
}

// ProjectRoleBinding grants a role within the same project to OIDC groups.
type ProjectRoleBinding struct {
	Role   string   `hcl:"role,label" json:"role" yaml:"role"`
	Groups []string `hcl:"groups" json:"groups" yaml:"groups"`
}

func (a ProjectAction) valid() bool {
	switch a {
	case ActionView, ActionSync, ActionRollback, ActionRollout, ActionOrphanRetain, ActionOrphanDelete, ActionAuditRead:
		return true
	}
	return false
}

// OperationAction maps a submitted operation to its required permission.
func OperationAction(operation string) (ProjectAction, bool) {
	switch operation {
	case "sync":
		return ActionSync, true
	case "rollback", "track":
		return ActionRollback, true
	case "pause", "resume", "cancel":
		return ActionRollout, true
	case "retain":
		return ActionOrphanRetain, true
	case "delete":
		return ActionOrphanDelete, true
	}
	return "", false
}

func (p Project) validateRoles() error {
	roles := make(map[string]bool, len(p.Roles))
	for _, role := range p.Roles {
		if role.Name == "" || role.Name == "*" || strings.TrimSpace(role.Name) != role.Name {
			return fmt.Errorf("project %q has invalid role name %q", p.Name, role.Name)
		}
		if roles[role.Name] {
			return fmt.Errorf("project %q has duplicate role %q", p.Name, role.Name)
		}
		roles[role.Name] = true
		if len(role.Actions) == 0 {
			return fmt.Errorf("project %q role %q requires actions", p.Name, role.Name)
		}
		for _, action := range role.Actions {
			if !action.valid() {
				return fmt.Errorf("project %q role %q has unknown action %q", p.Name, role.Name, action)
			}
		}
	}
	for _, binding := range p.RoleBindings {
		if !roles[binding.Role] {
			return fmt.Errorf("project %q has a binding for unknown role %q", p.Name, binding.Role)
		}
		if len(binding.Groups) == 0 {
			return fmt.Errorf("project %q role %q binding requires groups", p.Name, binding.Role)
		}
		for _, group := range binding.Groups {
			if group == "" || group == "*" || strings.TrimSpace(group) != group {
				return fmt.Errorf("project %q role %q has invalid group %q", p.Name, binding.Role, group)
			}
		}
	}
	return nil
}

// Allows reports whether the authenticated groups may take an action.
func (p ProjectPolicy) Allows(project string, action ProjectAction, groups []string) bool {
	if !action.valid() {
		return false
	}
	if !p.Configured() {
		return true
	}
	if project == "" {
		project = "default"
	}
	entry, exists := p.projects[project]
	return exists && entry.allows(action, groups)
}

// AllowsAny reports whether the authenticated groups have access to an action in any project.
func (p ProjectPolicy) AllowsAny(action ProjectAction, groups []string) bool {
	if !action.valid() {
		return false
	}
	if !p.Configured() {
		return true
	}
	for _, project := range p.projects {
		if project.allows(action, groups) {
			return true
		}
	}
	return false
}

func (p Project) allows(action ProjectAction, groups []string) bool {
	if hasGroup(p.SyncGroups, groups) || (action == ActionView || action == ActionAuditRead) && hasGroup(p.ViewGroups, groups) {
		return true
	}
	for _, role := range p.Roles {
		if !slices.Contains(role.Actions, action) {
			continue
		}
		for _, binding := range p.RoleBindings {
			if binding.Role == role.Name && hasGroup(binding.Groups, groups) {
				return true
			}
		}
	}
	return false
}
