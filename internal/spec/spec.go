// Package spec defines Application, Project, Source, SyncPolicy, and Destination
// specifications for tug, supporting HCL, YAML, and JSON declarations.
package spec

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/hashicorp/hcl/v2/gohcl"
	"github.com/hashicorp/hcl/v2/hclparse"
	"gopkg.in/yaml.v3"
)

// DefaultPollInterval is the default interval between Git repository polls.
const DefaultPollInterval = 1 * time.Minute

// Application declares a desired deployment target backed by a Git repository
// or local path.
type Application struct {
	Name               string            `json:"name" yaml:"name" hcl:"name,label"`
	Namespace          string            `json:"namespace,omitempty" yaml:"namespace,omitempty" hcl:"namespace,optional"`
	Project            string            `json:"project,omitempty" yaml:"project,omitempty" hcl:"project,optional"`
	Description        string            `json:"description,omitempty" yaml:"description,omitempty" hcl:"description,optional"`
	Labels             map[string]string `json:"labels,omitempty" yaml:"labels,omitempty" hcl:"labels,optional"`
	Source             Source            `json:"source" yaml:"source" hcl:"source,block"`
	Destination        Destination       `json:"destination,omitempty" yaml:"destination,omitempty" hcl:"destination,block"`
	SyncPolicy         SyncPolicy        `json:"sync_policy,omitempty" yaml:"sync_policy,omitempty" hcl:"sync_policy,block"`
	ApplicationSet     string            `json:"-" yaml:"-"`
	RegionalDeployment string            `json:"-" yaml:"-"`
	Rollout            *Rollout          `json:"-" yaml:"-"`
}

// Source identifies where desired Nomad manifests are located.
type Source struct {
	RepoURL        string            `json:"repo_url" yaml:"repo_url" hcl:"repo_url"`
	Path           string            `json:"path,omitempty" yaml:"path,omitempty" hcl:"path,optional"`
	TargetRevision string            `json:"target_revision,omitempty" yaml:"target_revision,omitempty" hcl:"target_revision,optional"`
	PollInterval   string            `json:"poll_interval,omitempty" yaml:"poll_interval,omitempty" hcl:"poll_interval,optional"`
	Variables      map[string]string `json:"variables,omitempty" yaml:"variables,omitempty" hcl:"variables,optional"`
}

// ParsedPollInterval parses Source.PollInterval or returns DefaultPollInterval.
func (s Source) ParsedPollInterval() time.Duration {
	if s.PollInterval == "" {
		return DefaultPollInterval
	}
	d, err := time.ParseDuration(s.PollInterval)
	if err != nil || d <= 0 {
		return DefaultPollInterval
	}
	return d
}

// Destination identifies the target Nomad namespace and region.
type Destination struct {
	Namespace string `json:"namespace,omitempty" yaml:"namespace,omitempty" hcl:"namespace,optional"`
	Region    string `json:"region,omitempty" yaml:"region,omitempty" hcl:"region,optional"`
}

// SyncPolicy governs how tug reconciles differences between Git and Nomad.
type SyncPolicy struct {
	Automated  bool `json:"automated" yaml:"automated" hcl:"automated,optional"`
	Prune      bool `json:"prune" yaml:"prune" hcl:"prune,optional"`
	SelfHeal   bool `json:"self_heal" yaml:"self_heal" hcl:"self_heal,optional"`
	Adopt      bool `json:"adopt,omitempty" yaml:"adopt,omitempty" hcl:"adopt,optional"`
	AllowEmpty bool `json:"allow_empty,omitempty" yaml:"allow_empty,omitempty" hcl:"allow_empty,optional"`
}

// ApplyDefaults populates default fields on Application.
func (a *Application) ApplyDefaults() {
	if a.Namespace == "" {
		a.Namespace = "default"
	}
	if a.Project == "" {
		a.Project = "default"
	}
	if a.Source.Path == "" {
		a.Source.Path = "."
	}
	if a.Source.TargetRevision == "" {
		a.Source.TargetRevision = "HEAD"
	}
	if a.Source.PollInterval == "" {
		a.Source.PollInterval = DefaultPollInterval.String()
	}
	if a.Destination.Namespace == "" {
		a.Destination.Namespace = a.Namespace
	}
}

// Validate checks that required fields on Application are valid.
func (a *Application) Validate() error {
	if strings.TrimSpace(a.Name) == "" {
		return errors.New("application name is required")
	}
	for _, part := range []string{a.Name, a.Namespace} {
		if part == "." || part == ".." || strings.ContainsAny(part, "/\\\x00") {
			return fmt.Errorf("application %q has an invalid name or namespace", a.Name)
		}
	}
	if strings.TrimSpace(a.Source.RepoURL) == "" {
		return fmt.Errorf("application %q requires source.repo_url", a.Name)
	}
	if a.Source.PollInterval != "" {
		if _, err := time.ParseDuration(a.Source.PollInterval); err != nil {
			return fmt.Errorf("application %q has invalid source.poll_interval %q: %w", a.Name, a.Source.PollInterval, err)
		}
	}
	return nil
}

// KeyName returns namespace/name for the Application.
func (a Application) KeyName() string {
	ns := a.Namespace
	if ns == "" {
		ns = "default"
	}
	return ns + "/" + a.Name
}

type hclRoot struct {
	Applications        []hclApplication        `hcl:"application,block"`
	ApplicationSets     []hclApplicationSet     `hcl:"application_set,block"`
	RegionalDeployments []hclRegionalDeployment `hcl:"regional_deployment,block"`
}

type hclApplication struct {
	Name   string      `hcl:"name,label"`
	Config hclTemplate `hcl:",remain"`
}

type hclTemplate struct {
	Namespace   string            `hcl:"namespace,optional"`
	Project     string            `hcl:"project,optional"`
	Description string            `hcl:"description,optional"`
	Labels      map[string]string `hcl:"labels,optional"`
	Source      Source            `hcl:"source,block"`
	Destination *Destination      `hcl:"destination,block"`
	SyncPolicy  *SyncPolicy       `hcl:"sync_policy,block"`
}

func (h hclTemplate) toApplication() Application {
	app := Application{
		Namespace:   h.Namespace,
		Project:     h.Project,
		Description: h.Description,
		Labels:      h.Labels,
		Source:      h.Source,
	}
	if h.Destination != nil {
		app.Destination = *h.Destination
	}
	if h.SyncPolicy != nil {
		app.SyncPolicy = *h.SyncPolicy
	}
	return app
}

type hclApplicationSet struct {
	Name       string                 `hcl:"name,label"`
	Template   hclNamedTemplate       `hcl:"template,block"`
	Generators []applicationGenerator `hcl:"generator,block"`
	Targets    []applicationTarget    `hcl:"target,block"`
	Rollout    *Rollout               `hcl:"rollout,block"`
}

type hclNamedTemplate struct {
	Name   string      `hcl:"name,optional"`
	Config hclTemplate `hcl:",remain"`
}

type hclRegionalDeployment struct {
	Name     string              `hcl:"name,label"`
	Template hclTemplate         `hcl:"template,block"`
	Targets  []applicationTarget `hcl:"target,block"`
	Rollout  *Rollout            `hcl:"rollout,block"`
}

type applicationSet struct {
	Name       string                 `json:"name" yaml:"name"`
	Template   Application            `json:"template" yaml:"template"`
	Generators []applicationGenerator `json:"generators" yaml:"generators"`
	Targets    []applicationTarget    `json:"targets,omitempty" yaml:"targets,omitempty"`
	Rollout    *Rollout               `json:"rollout,omitempty" yaml:"rollout,omitempty"`
}

type regionalDeployment struct {
	Name     string              `json:"name" yaml:"name"`
	Template Application         `json:"template" yaml:"template"`
	Targets  []applicationTarget `json:"targets" yaml:"targets"`
	Rollout  *Rollout            `json:"rollout,omitempty" yaml:"rollout,omitempty"`
}

type applicationTarget struct {
	Region    string            `json:"region" yaml:"region" hcl:"region,label"`
	Namespace string            `json:"namespace" yaml:"namespace" hcl:"namespace,optional"`
	Variables map[string]string `json:"variables" yaml:"variables" hcl:"variables,optional"`
}

type applicationDocument struct {
	Application         `yaml:",inline"`
	Applications        []Application        `json:"applications" yaml:"applications"`
	ApplicationSets     []applicationSet     `json:"application_sets" yaml:"application_sets"`
	RegionalDeployments []regionalDeployment `json:"regional_deployments" yaml:"regional_deployments"`
}

func (d applicationDocument) applications() []Application {
	if d.Applications != nil || d.ApplicationSets != nil || d.RegionalDeployments != nil {
		return d.Applications
	}
	return []Application{d.Application}
}

func (s regionalDeployment) expand() ([]Application, error) {
	if strings.TrimSpace(s.Name) == "" {
		return nil, errors.New("regional deployment name is required")
	}
	if len(s.Targets) == 0 {
		return nil, fmt.Errorf("regional deployment %q requires at least one target", s.Name)
	}

	apps := make([]Application, 0, len(s.Targets))
	for _, target := range s.Targets {
		if strings.TrimSpace(target.Region) == "" {
			return nil, fmt.Errorf("regional deployment %q requires a region for each target", s.Name)
		}
		app := s.Template
		app.Name = s.Name + "-" + target.Region
		app.RegionalDeployment = s.Name
		app.Destination.Region = target.Region
		if target.Namespace != "" {
			app.Destination.Namespace = target.Namespace
		}
		app.Labels = maps.Clone(s.Template.Labels)
		if len(app.Source.Variables)+len(target.Variables) > 0 {
			app.Source.Variables = make(map[string]string, len(s.Template.Source.Variables)+len(target.Variables))
			maps.Copy(app.Source.Variables, s.Template.Source.Variables)
			maps.Copy(app.Source.Variables, target.Variables)
		}
		apps = append(apps, app)
	}
	if err := s.attachRollout(apps); err != nil {
		return nil, err
	}
	return apps, nil
}

// ParseApplicationFile parses a standalone Application, RegionalDeployment, or
// ApplicationSet file. Use ReadApplications when a Git generator needs a fetcher.
func ParseApplicationFile(path string) ([]Application, error) {
	specs, err := ReadApplications(path)
	if err != nil {
		return nil, err
	}
	return specs.Expand(context.Background(), nil)
}

// ParseApplicationBytes parses specs using the filename extension as a format hint.
func ParseApplicationBytes(data []byte, filename string) ([]Application, error) {
	doc, err := parseApplicationDocument(data, filename)
	if err != nil {
		return nil, err
	}
	return (&ApplicationSpecs{documents: []specDocument{{filename, doc}}}).Expand(context.Background(), nil)
}

func parseApplicationDocument(data []byte, filename string) (applicationDocument, error) {
	ext := strings.ToLower(filepath.Ext(filename))
	var doc applicationDocument

	switch ext {
	case ".hcl":
		file, diags := hclparse.NewParser().ParseHCL(data, filename)
		if diags.HasErrors() {
			return doc, fmt.Errorf("parse HCL %s: %s", filename, diags.Error())
		}
		var root hclRoot
		if diags := gohcl.DecodeBody(file.Body, nil, &root); diags.HasErrors() {
			return doc, fmt.Errorf("decode HCL %s: %s", filename, diags.Error())
		}
		doc.Applications = make([]Application, 0, len(root.Applications))
		for _, ha := range root.Applications {
			app := ha.Config.toApplication()
			app.Name = ha.Name
			doc.Applications = append(doc.Applications, app)
		}
		for _, set := range root.ApplicationSets {
			app := set.Template.Config.toApplication()
			app.Name = set.Template.Name
			doc.ApplicationSets = append(doc.ApplicationSets, applicationSet{
				Name:       set.Name,
				Template:   app,
				Generators: set.Generators,
				Targets:    set.Targets,
				Rollout:    set.Rollout,
			})
		}
		for _, deployment := range root.RegionalDeployments {
			doc.RegionalDeployments = append(doc.RegionalDeployments, regionalDeployment{
				Name:     deployment.Name,
				Template: deployment.Template.toApplication(),
				Targets:  deployment.Targets,
				Rollout:  deployment.Rollout,
			})
		}
	case ".json":
		if strings.HasPrefix(strings.TrimSpace(string(data)), "[") {
			if err := json.Unmarshal(data, &doc.Applications); err != nil {
				return doc, fmt.Errorf("parse JSON array %s: %w", filename, err)
			}
		} else if err := json.Unmarshal(data, &doc); err != nil {
			return doc, fmt.Errorf("parse JSON %s: %w", filename, err)
		}
	case ".yaml", ".yml":
		var node yaml.Node
		if err := yaml.Unmarshal(data, &node); err != nil {
			return doc, fmt.Errorf("parse YAML %s: %w", filename, err)
		}
		var err error
		if len(node.Content) == 1 && node.Content[0].Kind == yaml.SequenceNode {
			err = node.Decode(&doc.Applications)
		} else {
			err = node.Decode(&doc)
		}
		if err != nil {
			return doc, fmt.Errorf("decode YAML %s: %w", filename, err)
		}
	default:
		return doc, fmt.Errorf("unsupported application spec file extension %q in %s", ext, filename)
	}
	return doc, nil
}

type specDocument struct {
	filename string
	document applicationDocument
}

// ApplicationSpecs stores parsed definitions independently of their checkout.
// Expand it after releasing an upstream checkout lease.
type ApplicationSpecs struct {
	documents []specDocument
	sorted    bool
}

// ReadApplications parses definitions from one file or a directory tree. A
// directory scan includes *.app, *.appset, and *.regional HCL, YAML, and JSON.
func ReadApplications(path string) (*ApplicationSpecs, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	files := []string{path}
	if info.IsDir() {
		files, err = findApplicationFiles(path)
		if err != nil {
			return nil, err
		}
	}

	specs := &ApplicationSpecs{sorted: info.IsDir()}
	for _, filename := range files {
		data, err := os.ReadFile(filename)
		if err != nil {
			return nil, fmt.Errorf("read application file %s: %w", filename, err)
		}
		doc, err := parseApplicationDocument(data, filename)
		if err != nil {
			return nil, err
		}
		specs.documents = append(specs.documents, specDocument{filename, doc})
	}
	return specs, nil
}

func findApplicationFiles(dir string) ([]string, error) {
	var files []string
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if strings.HasPrefix(d.Name(), ".") && path != dir {
				return filepath.SkipDir
			}
			return nil
		}
		if d.Type()&os.ModeSymlink == 0 && isAppSpecFile(d.Name()) {
			files = append(files, path)
		}
		return nil
	})
	return files, err
}

// ApplicationSetNames lists declared generator-driven ApplicationSets without
// evaluating their generators.
func (s *ApplicationSpecs) ApplicationSetNames() []string {
	names := make(map[string]bool)
	for _, source := range s.documents {
		for _, set := range source.document.ApplicationSets {
			if !set.isLegacyRegional() {
				names[set.Name] = true
			}
		}
	}
	out := make([]string, 0, len(names))
	for name := range names {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// Expand resolves and validates Applications, including all generated results.
func (s *ApplicationSpecs) Expand(ctx context.Context, fetch GeneratorFetcher) ([]Application, error) {
	if err := s.validateNames(); err != nil {
		return nil, err
	}
	seen := make(map[string]string)
	var all []Application
	for _, source := range s.documents {
		doc := source.document
		apps := append([]Application(nil), doc.applications()...)
		for _, regional := range doc.RegionalDeployments {
			generated, err := regional.expand()
			if err != nil {
				return nil, fmt.Errorf("%s: %w", source.filename, err)
			}
			apps = append(apps, generated...)
		}
		for _, set := range doc.ApplicationSets {
			generated, err := set.expand(ctx, fetch)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", source.filename, err)
			}
			apps = append(apps, generated...)
		}
		for _, app := range apps {
			app.ApplyDefaults()
			if err := app.Validate(); err != nil {
				return nil, fmt.Errorf("%s: %w", source.filename, err)
			}
			key := app.KeyName()
			if prev, exists := seen[key]; exists {
				return nil, fmt.Errorf("duplicate application %q defined in %s and %s", key, prev, source.filename)
			}
			seen[key] = source.filename
			all = append(all, app)
		}
	}
	if s.sorted {
		sort.Slice(all, func(i, j int) bool {
			return all[i].KeyName() < all[j].KeyName()
		})
	}
	return all, nil
}

func (s *ApplicationSpecs) validateNames() error {
	sets := make(map[string]string)
	regional := make(map[string]string)
	check := func(names map[string]string, kind, name, filename string) error {
		if name == "" || strings.TrimSpace(name) != name || name == "." || name == ".." || strings.ContainsAny(name, "/\\\x00") {
			return fmt.Errorf("%s: invalid %s name %q", filename, kind, name)
		}
		if prev, exists := names[name]; exists {
			return fmt.Errorf("duplicate %s %q defined in %s and %s", kind, name, prev, filename)
		}
		names[name] = filename
		return nil
	}
	for _, source := range s.documents {
		for _, set := range source.document.ApplicationSets {
			if set.isLegacyRegional() {
				if len(set.Generators) > 0 {
					return fmt.Errorf("%s: application set %q cannot combine generators and regional targets or rollout", source.filename, set.Name)
				}
				if err := check(regional, "regional deployment", set.Name, source.filename); err != nil {
					return err
				}
			} else if err := check(sets, "application set", set.Name, source.filename); err != nil {
				return err
			}
		}
		for _, deployment := range source.document.RegionalDeployments {
			if err := check(regional, "regional deployment", deployment.Name, source.filename); err != nil {
				return err
			}
		}
	}
	return nil
}

// LoadApplicationsFromDir discovers and expands standalone, List, and Matrix
// specs without an external Git fetcher. It also accepts a single file.
func LoadApplicationsFromDir(path string) ([]Application, error) {
	return LoadApplicationsFromDirWithGenerators(context.Background(), path, nil)
}

// LoadApplicationsFromDirWithGenerators reads and expands one file or directory.
func LoadApplicationsFromDirWithGenerators(ctx context.Context, path string, fetch GeneratorFetcher) ([]Application, error) {
	specs, err := ReadApplications(path)
	if err != nil {
		return nil, err
	}
	return specs.Expand(ctx, fetch)
}

func isAppSpecFile(name string) bool {
	lower := strings.ToLower(name)
	for _, suffix := range []string{
		".app.hcl", ".app.yaml", ".app.yml", ".app.json",
		".appset.hcl", ".appset.yaml", ".appset.yml", ".appset.json",
		".regional.hcl", ".regional.yaml", ".regional.yml", ".regional.json",
	} {
		if strings.HasSuffix(lower, suffix) {
			return true
		}
	}
	return false
}
