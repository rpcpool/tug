package spec

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/hashicorp/hcl/v2/gohcl"
	"github.com/hashicorp/hcl/v2/hclparse"
	"gopkg.in/yaml.v3"
)

// Project defines the sources, destinations, and resource kinds an Application
// may use, and which authenticated groups have access to its Applications.
type Project struct {
	Name             string               `hcl:"name,label" json:"name" yaml:"name"`
	Sources          []string             `hcl:"sources,optional" json:"sources" yaml:"sources"`
	Destinations     []Destination        `hcl:"destination,block" json:"destinations" yaml:"destinations"`
	Kinds            []string             `hcl:"kinds,optional" json:"kinds" yaml:"kinds"`
	ViewGroups       []string             `hcl:"view_groups,optional" json:"view_groups" yaml:"view_groups"`
	SyncGroups       []string             `hcl:"sync_groups,optional" json:"sync_groups" yaml:"sync_groups"`
	Roles            []ProjectRole        `hcl:"role,block" json:"roles" yaml:"roles"`
	RoleBindings     []ProjectRoleBinding `hcl:"role_binding,block" json:"role_bindings" yaml:"role_bindings"`
	PublicRead       bool                 `hcl:"public_read,optional" json:"public_read" yaml:"public_read"`
	RequirePlacement bool                 `hcl:"require_placement,optional" json:"require_placement" yaml:"require_placement"`
}

type projectDocument struct {
	Projects []Project `hcl:"project,block" json:"projects" yaml:"projects"`
}

// ProjectPolicy is an immutable set of explicit projects. Its zero value
// preserves access for installations without project policy configuration.
type ProjectPolicy struct {
	projects map[string]Project
}

// LoadProjects loads a dedicated HCL, YAML, or JSON project policy file.
// An empty path disables project policies.
func LoadProjects(path string) (ProjectPolicy, error) {
	if path == "" {
		return ProjectPolicy{}, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return ProjectPolicy{}, err
	}

	var doc projectDocument
	switch strings.ToLower(filepath.Ext(path)) {
	case ".hcl":
		file, diags := hclparse.NewParser().ParseHCL(data, path)
		if diags.HasErrors() {
			return ProjectPolicy{}, fmt.Errorf("parse projects: %s", diags.Error())
		}
		if diags := gohcl.DecodeBody(file.Body, nil, &doc); diags.HasErrors() {
			return ProjectPolicy{}, fmt.Errorf("decode projects: %s", diags.Error())
		}
	case ".json":
		decoder := json.NewDecoder(bytes.NewReader(data))
		decoder.DisallowUnknownFields()
		err = decodeProjectDocument(decoder.Decode, &doc)
	case ".yaml", ".yml":
		decoder := yaml.NewDecoder(bytes.NewReader(data))
		decoder.KnownFields(true)
		err = decodeProjectDocument(decoder.Decode, &doc)
	default:
		err = fmt.Errorf("unsupported project policy file extension %q", filepath.Ext(path))
	}
	if err != nil {
		return ProjectPolicy{}, fmt.Errorf("%s: %w", path, err)
	}

	policy := ProjectPolicy{projects: make(map[string]Project, len(doc.Projects))}
	for _, project := range doc.Projects {
		if err := project.validate(); err != nil {
			return ProjectPolicy{}, fmt.Errorf("%s: %w", path, err)
		}
		if _, exists := policy.projects[project.Name]; exists {
			return ProjectPolicy{}, fmt.Errorf("%s: duplicate project %q", path, project.Name)
		}
		policy.projects[project.Name] = project
	}
	return policy, nil
}

func decodeProjectDocument(decode func(any) error, doc *projectDocument) error {
	if err := decode(doc); err != nil {
		return err
	}
	var extra any
	if err := decode(&extra); err != io.EOF {
		return fmt.Errorf("expected one project document")
	}
	return nil
}

func (p Project) validate() error {
	if p.Name == "" || p.Name == "*" || strings.TrimSpace(p.Name) != p.Name {
		return fmt.Errorf("invalid project name %q", p.Name)
	}
	for _, kind := range p.Kinds {
		switch kind {
		case "*", "Job", "Namespace", "Quota", "Volume", "Variable":
		default:
			return fmt.Errorf("project %q has unknown resource kind %q", p.Name, kind)
		}
	}
	for _, destination := range p.Destinations {
		if destination.Namespace == "" {
			return fmt.Errorf("project %q destination requires a namespace", p.Name)
		}
	}
	return p.validateRoles()
}

// Configured reports whether an explicit project policy file was loaded. An
// empty explicit file denies all projects.
func (p ProjectPolicy) Configured() bool {
	return p.projects != nil
}

// RequiresPlacement reports whether the project requires a feasible Nomad plan before job registration.
func (p ProjectPolicy) RequiresPlacement(app Application) bool {
	app.ApplyDefaults()
	return p.projects[app.Project].RequirePlacement
}

// ValidateGeneratorSource authorizes the Git input before a generator fetches it.
func (p ProjectPolicy) ValidateGeneratorSource(project, repoURL string) error {
	if !p.Configured() {
		return nil
	}
	if project == "" {
		project = "default"
	}
	policy, ok := p.projects[project]
	if !ok || !allows(policy.Sources, strings.TrimSpace(repoURL)) {
		return fmt.Errorf("generator source is denied by project %q", project)
	}
	return nil
}

// ValidateApplication checks the source and declared destination.
func (p ProjectPolicy) ValidateApplication(app Application) error {
	if !p.Configured() {
		return nil
	}
	app.ApplyDefaults()
	project, exists := p.projects[app.Project]
	if !exists {
		return fmt.Errorf("application %q references unknown project %q", app.KeyName(), app.Project)
	}
	if !allows(project.Sources, app.Source.RepoURL) {
		return fmt.Errorf("application %q source is denied by project %q", app.KeyName(), app.Project)
	}
	return project.validateDestination(app, app.Destination.Region, app.Destination.Namespace)
}

// ValidateResource checks the kind and actual Nomad destination of a resource.
// Call ValidateApplication separately before loading Application manifests.
func (p ProjectPolicy) ValidateResource(app Application, kind, region, namespace string) error {
	if !p.Configured() {
		return nil
	}
	app.ApplyDefaults()
	project, exists := p.projects[app.Project]
	if !exists {
		return fmt.Errorf("application %q references unknown project %q", app.KeyName(), app.Project)
	}
	if !allows(project.Kinds, kind) {
		return fmt.Errorf("application %q resource kind %q is denied by project %q", app.KeyName(), kind, app.Project)
	}
	return project.validateDestination(app, region, namespace)
}

func (p Project) validateDestination(app Application, region, namespace string) error {
	for _, destination := range p.Destinations {
		if (destination.Region == "*" || destination.Region == region) &&
			(destination.Namespace == "*" || destination.Namespace == namespace) {
			return nil
		}
	}
	return fmt.Errorf("application %q destination region %q namespace %q is denied by project %q", app.KeyName(), region, namespace, p.Name)
}

// CanAnonymousView reports whether a project is visible to unauthenticated readers.
func (p ProjectPolicy) CanAnonymousView(project string) bool {
	if !p.Configured() {
		return false
	}
	if project == "" {
		project = "default"
	}
	entry, exists := p.projects[project]
	return exists && entry.PublicRead
}

func allows(list []string, value string) bool {
	return slices.Contains(list, "*") || slices.Contains(list, value)
}

func hasGroup(allowed, groups []string) bool {
	return slices.ContainsFunc(groups, func(group string) bool {
		return group != "" && slices.Contains(allowed, group)
	})
}
