package spec

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"text/template"

	"gopkg.in/yaml.v3"
)

// GeneratorFetcher supplies the root of a Git checkout. Expand calls release
// as soon as it finishes scanning that checkout, before using another one.
type GeneratorFetcher func(ctx context.Context, project string, source Source) (root string, release func(), err error)

type parameters = map[string]string

type applicationGenerator struct {
	List   *listGenerator   `hcl:"list,block" json:"list" yaml:"list"`
	Git    *gitGenerator    `hcl:"git,block" json:"git" yaml:"git"`
	Matrix *matrixGenerator `hcl:"matrix,block" json:"matrix" yaml:"matrix"`
}

type listGenerator struct {
	Elements []parameters `hcl:"elements" json:"elements" yaml:"elements"`
}

type gitGenerator struct {
	RepoURL        string   `hcl:"repo_url" json:"repo_url" yaml:"repo_url"`
	TargetRevision string   `hcl:"target_revision,optional" json:"target_revision" yaml:"target_revision"`
	Directories    []string `hcl:"directories,optional" json:"directories" yaml:"directories"`
	Files          []string `hcl:"files,optional" json:"files" yaml:"files"`
}

type matrixGenerator struct {
	Generators []applicationGenerator `hcl:"generator,block" json:"generators" yaml:"generators"`
}

func (s applicationSet) isLegacyRegional() bool {
	return s.Targets != nil || s.Rollout != nil
}

func (s applicationSet) expand(ctx context.Context, fetch GeneratorFetcher) ([]Application, error) {
	if s.isLegacyRegional() {
		return regionalDeployment{Name: s.Name, Template: s.Template, Targets: s.Targets, Rollout: s.Rollout}.expand()
	}
	if len(s.Generators) == 0 {
		return nil, fmt.Errorf("application set %q requires at least one generator", s.Name)
	}
	if strings.TrimSpace(s.Template.Name) == "" {
		return nil, fmt.Errorf("application set %q requires template.name", s.Name)
	}
	project := s.Template.Project
	if project == "" {
		project = "default"
	}
	var apps []Application
	for i, generator := range s.Generators {
		rows, err := generator.generate(ctx, project, fetch)
		if err != nil {
			return nil, fmt.Errorf("application set %q generator %d: %w", s.Name, i+1, err)
		}
		for j, row := range rows {
			app, err := renderApplication(s.Template, row)
			if err != nil {
				return nil, fmt.Errorf("application set %q generator %d row %d: %w", s.Name, i+1, j+1, err)
			}
			app.ApplicationSet = s.Name
			apps = append(apps, app)
		}
	}
	return apps, nil
}

func (g applicationGenerator) generate(ctx context.Context, project string, fetch GeneratorFetcher) ([]parameters, error) {
	var configured int
	for _, present := range []bool{g.List != nil, g.Git != nil, g.Matrix != nil} {
		if present {
			configured++
		}
	}
	if configured != 1 {
		return nil, fmt.Errorf("generator requires exactly one of list, git, or matrix")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	switch {
	case g.List != nil:
		if g.List.Elements == nil {
			return nil, fmt.Errorf("list generator requires elements")
		}
		for _, row := range g.List.Elements {
			if row == nil {
				return nil, fmt.Errorf("list generator elements must be parameter maps")
			}
		}
		return g.List.Elements, nil
	case g.Git != nil:
		return g.Git.generate(ctx, project, fetch)
	default:
		return g.Matrix.generate(ctx, project, fetch)
	}
}

func (m matrixGenerator) generate(ctx context.Context, project string, fetch GeneratorFetcher) ([]parameters, error) {
	if len(m.Generators) < 2 {
		return nil, fmt.Errorf("matrix generator requires at least two child generators")
	}
	out := []parameters{{}}
	for i, child := range m.Generators {
		rows, err := child.generate(ctx, project, fetch)
		if err != nil {
			return nil, fmt.Errorf("matrix child %d: %w", i+1, err)
		}
		var next []parameters
		for _, left := range out {
			for _, right := range rows {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				row := maps.Clone(left)
				for _, key := range slices.Sorted(maps.Keys(right)) {
					value := right[key]
					if previous, exists := row[key]; exists && previous != value {
						return nil, fmt.Errorf("matrix child %d conflicts on parameter %q", i+1, key)
					}
					row[key] = value
				}
				next = append(next, row)
			}
		}
		out = next
	}
	return out, nil
}

func (g gitGenerator) generate(ctx context.Context, project string, fetch GeneratorFetcher) ([]parameters, error) {
	fileMode := len(g.Files) != 0
	if strings.TrimSpace(g.RepoURL) == "" || fileMode == (len(g.Directories) != 0) {
		return nil, fmt.Errorf("git generator requires repo_url and exactly one of directories or files")
	}
	input := g.Directories
	if fileMode {
		input = g.Files
	}
	patterns := make([]string, 0, len(input))
	for _, directory := range input {
		pattern := path.Clean(directory)
		if directory == "" || strings.Contains(directory, `\`) || !filepath.IsLocal(filepath.FromSlash(pattern)) {
			return nil, fmt.Errorf("git generator pattern %q must stay within the checkout", directory)
		}
		if _, err := path.Match(pattern, ""); err != nil {
			return nil, fmt.Errorf("git generator pattern %q: %w", directory, err)
		}
		patterns = append(patterns, pattern)
	}
	if fetch == nil {
		return nil, fmt.Errorf("git generator requires a Git fetcher")
	}
	revision := g.TargetRevision
	if revision == "" {
		revision = "HEAD"
	}
	root, release, err := fetch(ctx, project, Source{RepoURL: g.RepoURL, Path: ".", TargetRevision: revision})
	if release != nil {
		defer release()
	}
	if err != nil {
		return nil, fmt.Errorf("git generator checkout: %w", err)
	}
	if root == "" {
		return nil, fmt.Errorf("git generator received an empty checkout path")
	}
	checkout, err := os.OpenRoot(root)
	if err != nil {
		return nil, fmt.Errorf("open git generator checkout: %w", err)
	}
	defer checkout.Close()
	fsys := checkout.FS()
	seen := make(map[string]bool)
	for _, pattern := range patterns {
		matches, err := fs.Glob(fsys, pattern)
		if err != nil {
			return nil, fmt.Errorf("git generator pattern %q: %w", pattern, err)
		}
		for _, match := range matches {
			if slices.Contains(strings.Split(match, "/"), ".git") {
				continue
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			info, err := fs.Stat(fsys, match)
			if err != nil {
				return nil, fmt.Errorf("inspect git path %q: %w", match, err)
			}
			if fileMode && info.Mode().IsRegular() || !fileMode && info.IsDir() {
				seen[match] = true
			}
		}
	}
	var out []parameters
	for _, match := range slices.Sorted(maps.Keys(seen)) {
		if fileMode {
			row, err := readGeneratorRecord(fsys, match)
			if err != nil {
				return nil, fmt.Errorf("git generator file %q: %w", match, err)
			}
			out = append(out, row)
		} else {
			out = append(out, parameters{"path": match, "path_basename": path.Base(match)})
		}
	}
	return out, nil
}

func readGeneratorRecord(fsys fs.FS, name string) (parameters, error) {
	ext := strings.ToLower(path.Ext(name))
	if ext != ".json" && ext != ".yaml" && ext != ".yml" {
		return nil, fmt.Errorf("expected a JSON or YAML parameter file")
	}
	file, err := fsys.Open(name)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	const maxSize = 1 << 20
	data, err := io.ReadAll(io.LimitReader(file, maxSize+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxSize {
		return nil, fmt.Errorf("parameter file exceeds 1 MiB")
	}
	if ext == ".json" && !json.Valid(data) {
		return nil, fmt.Errorf("invalid JSON")
	}
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	var record parameters
	if err := decoder.Decode(&record); err != nil {
		return nil, err
	}
	if record == nil {
		return nil, fmt.Errorf("expected a map of scalar parameters")
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("expected exactly one parameter document")
	}
	return record, nil
}

func renderApplication(app Application, row parameters) (Application, error) {
	fields := []struct {
		name  string
		value *string
	}{
		{"name", &app.Name},
		{"namespace", &app.Namespace},
		{"project", &app.Project},
		{"description", &app.Description},
		{"source.repo_url", &app.Source.RepoURL},
		{"source.path", &app.Source.Path},
		{"source.target_revision", &app.Source.TargetRevision},
		{"source.poll_interval", &app.Source.PollInterval},
		{"destination.namespace", &app.Destination.Namespace},
		{"destination.region", &app.Destination.Region},
	}
	for _, field := range fields {
		rendered, err := renderTemplate(field.name, *field.value, row)
		if err != nil {
			return Application{}, err
		}
		*field.value = rendered
	}
	for _, field := range []struct {
		name  string
		value *map[string]string
	}{
		{"labels", &app.Labels},
		{"source.variables", &app.Source.Variables},
	} {
		rendered, err := renderMap(field.name, *field.value, row)
		if err != nil {
			return Application{}, err
		}
		*field.value = rendered
	}
	return app, nil
}

func renderMap(field string, values, row map[string]string) (map[string]string, error) {
	if values == nil {
		return nil, nil
	}
	out := make(map[string]string, len(values))
	for _, key := range slices.Sorted(maps.Keys(values)) {
		name, err := renderTemplate(field+" key", key, row)
		if err != nil {
			return nil, err
		}
		if _, exists := out[name]; exists {
			return nil, fmt.Errorf("%s has duplicate rendered key %q", field, name)
		}
		value, err := renderTemplate(field+" value", values[key], row)
		if err != nil {
			return nil, err
		}
		out[name] = value
	}
	return out, nil
}

func renderTemplate(field, value string, row parameters) (string, error) {
	if !strings.Contains(value, "{{") {
		return value, nil
	}
	tmpl, err := template.New(field).Option("missingkey=error").Funcs(template.FuncMap{
		"index": func(params parameters, key string) (string, error) {
			value, exists := params[key]
			if !exists {
				return "", fmt.Errorf("missing generator parameter %q", key)
			}
			return value, nil
		},
	}).Parse(value)
	if err != nil {
		return "", err
	}
	var out strings.Builder
	if err := tmpl.Execute(&out, row); err != nil {
		return "", err
	}
	return out.String(), nil
}
