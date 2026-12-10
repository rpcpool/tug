// Package manifest discovers, parses, and hashes desired Nomad resource
// manifests from a directory (Jobs, Namespaces, Quotas, CSI Volumes, and Variables).
package manifest

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/gohcl"
	"github.com/hashicorp/hcl/v2/hclparse"
	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/admission"
	"github.com/rpcpool/triton/internal/jobblobs"
	"github.com/rpcpool/triton/internal/jobpins"
	"github.com/rpcpool/triton/internal/store"
	"gopkg.in/yaml.v3"
)

// JobHCLParser parses a Nomad HCL job specification into an *api.Job.
// For example, Nomad's client.Jobs().ParseHCL can be passed as an optional fallback.
type JobHCLParser func(jobHCL string, canonicalize bool) (*api.Job, error)

// Bundle holds all desired Nomad resources discovered from a target directory.
type Bundle struct {
	Hooks      []HookManifest
	Jobs       []JobManifest
	Namespaces []NamespaceManifest
	Quotas     []QuotaManifest
	Volumes    []VolumeManifest
	Variables  []VariableManifest
	Inventory  []store.ResourceRef
	Waves      map[string]int
	Digest     string
}

type HookManifest struct {
	JobManifest
	Phase             string
	ContinueOnFailure bool
}

// JobManifest wraps a parsed Nomad Job and its deterministic content hash.
type JobManifest struct {
	File   string
	RawHCL string
	Job    *api.Job
	Hash   string
}

// NamespaceManifest wraps a parsed Nomad Namespace and its content hash.
type NamespaceManifest struct {
	File      string
	Namespace *api.Namespace
	Hash      string
}

// QuotaManifest wraps a parsed Nomad QuotaSpec and its content hash.
type QuotaManifest struct {
	File  string
	Quota *api.QuotaSpec
	Hash  string
}

// VolumeManifest wraps a parsed Nomad CSIVolume and its content hash.
type VolumeManifest struct {
	File   string
	Volume *api.CSIVolume
	Hash   string
}

// VariableManifest wraps a parsed Nomad Variable and its content hash.
type VariableManifest struct {
	File     string
	Variable *api.Variable
	Hash     string
}

// LoaderOptions configures how LoadDir parses manifests.
type LoaderOptions struct {
	DefaultNamespace       string
	DefaultRegion          string
	Project                string
	JobParser              JobHCLParser
	Variables              map[string]string
	JobParserWithVariables func(*api.JobsParseRequest) (*api.Job, error)
	ArtifactPins           jobpins.Pins
	Admission              admission.Config
	BinaryVerification     jobblobs.Config
}

// LoadDir walks dir, parses all supported Nomad manifests, and computes a
// normalized ResourceInventory and deterministic bundle digest.
func LoadDir(dir string, opts LoaderOptions) (*Bundle, error) {
	if opts.DefaultNamespace == "" {
		opts.DefaultNamespace = "default"
	}

	root, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return nil, fmt.Errorf("resolve manifest directory %s: %w", dir, err)
	}
	var files []string
	err = filepath.WalkDir(root, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.Type()&os.ModeSymlink != 0 {
			resolved, err := filepath.EvalSymlinks(path)
			if err != nil {
				return err
			}
			rel, err := filepath.Rel(root, resolved)
			if err != nil || !filepath.IsLocal(rel) {
				return fmt.Errorf("symlink %s escapes the manifest directory", path)
			}
		}
		if d.IsDir() {
			if strings.HasPrefix(d.Name(), ".") && path != root {
				return filepath.SkipDir
			}
			return nil
		}
		files = append(files, path)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("walk manifest dir %s: %w", dir, err)
	}
	sort.Strings(files)

	b := &Bundle{}
	eval := variableContext(opts.Variables)
	for _, f := range files {
		lower := strings.ToLower(filepath.Base(f))
		switch {
		case strings.HasSuffix(lower, ".app.hcl"),
			strings.HasSuffix(lower, ".app.yaml"),
			strings.HasSuffix(lower, ".app.yml"),
			strings.HasSuffix(lower, ".app.json"),
			strings.HasSuffix(lower, ".appset.hcl"),
			strings.HasSuffix(lower, ".appset.yaml"),
			strings.HasSuffix(lower, ".appset.yml"),
			strings.HasSuffix(lower, ".appset.json"):
			// Skip Application and ApplicationSet spec files when loading target workload manifests
			continue
		case strings.HasSuffix(lower, ".namespace.hcl"),
			strings.HasSuffix(lower, ".namespace.json"),
			strings.HasSuffix(lower, ".namespace.yaml"),
			strings.HasSuffix(lower, ".namespace.yml"):
			ns, err := parseNamespaceFile(f, eval)
			if err != nil {
				return nil, err
			}
			b.Namespaces = append(b.Namespaces, *ns)
			b.Inventory = append(b.Inventory, store.ResourceRef{
				Kind:      store.ResourceKindNamespace,
				Namespace: "global",
				Name:      ns.Namespace.Name,
				Hash:      ns.Hash,
			})
		case strings.HasSuffix(lower, ".quota.hcl"),
			strings.HasSuffix(lower, ".quota.json"),
			strings.HasSuffix(lower, ".quota.yaml"),
			strings.HasSuffix(lower, ".quota.yml"):
			q, err := parseQuotaFile(f, eval)
			if err != nil {
				return nil, err
			}
			b.Quotas = append(b.Quotas, *q)
			b.Inventory = append(b.Inventory, store.ResourceRef{
				Kind:      store.ResourceKindQuota,
				Namespace: "global",
				Name:      q.Quota.Name,
				Hash:      q.Hash,
			})
		case strings.HasSuffix(lower, ".volume.hcl"),
			strings.HasSuffix(lower, ".volume.json"),
			strings.HasSuffix(lower, ".volume.yaml"),
			strings.HasSuffix(lower, ".volume.yml"):
			vol, err := parseVolumeFile(f, opts.DefaultNamespace, eval)
			if err != nil {
				return nil, err
			}
			b.Volumes = append(b.Volumes, *vol)
			b.Inventory = append(b.Inventory, store.ResourceRef{
				Kind:      store.ResourceKindVolume,
				Namespace: vol.Volume.Namespace,
				Name:      vol.Volume.ID,
				Hash:      vol.Hash,
			})
		case strings.HasSuffix(lower, ".var.hcl"),
			strings.HasSuffix(lower, ".var.json"),
			strings.HasSuffix(lower, ".var.yaml"),
			strings.HasSuffix(lower, ".var.yml"):
			v, err := parseVariableFile(f, opts.DefaultNamespace, eval)
			if err != nil {
				return nil, err
			}
			b.Variables = append(b.Variables, *v)
			b.Inventory = append(b.Inventory, store.ResourceRef{
				Kind:      store.ResourceKindVariable,
				Namespace: v.Variable.Namespace,
				Name:      v.Variable.Path,
				Hash:      v.Hash,
			})
		case strings.HasSuffix(lower, ".nomad.hcl"),
			strings.HasSuffix(lower, ".nomad"),
			strings.HasSuffix(lower, ".job.hcl"),
			strings.HasSuffix(lower, ".job.json"),
			strings.HasSuffix(lower, ".nomad.json"):
			jm, err := parseJobFile(f, opts)
			if err != nil {
				return nil, err
			}
			phase := ""
			switch {
			case strings.HasPrefix(lower, "pre-sync-"):
				phase = "PreSync"
			case strings.HasPrefix(lower, "post-sync-"):
				phase = "PostSync"
			}
			if phase != "" {
				if jm.Job.Type == nil || *jm.Job.Type != api.JobTypeBatch || jm.Job.IsPeriodic() || jm.Job.IsParameterized() || jm.Job.IsMultiregion() || len(jm.Job.TaskGroups) == 0 || (jm.Job.Stop != nil && *jm.Job.Stop) {
					return nil, fmt.Errorf("hook %s must be an active one-off regional batch job with task groups", f)
				}
				failure := jm.Job.Meta["tug.hook_failure"]
				if failure != "" && failure != "block" && failure != "continue" {
					return nil, fmt.Errorf("invalid tug.hook_failure in %s", f)
				}
				b.Hooks = append(b.Hooks, HookManifest{JobManifest: *jm, Phase: phase, ContinueOnFailure: failure == "continue"})
				continue
			}
			b.Jobs = append(b.Jobs, *jm)
			ns := opts.DefaultNamespace
			if jm.Job.Namespace != nil && *jm.Job.Namespace != "" {
				ns = *jm.Job.Namespace
			}
			b.Inventory = append(b.Inventory, store.ResourceRef{
				Kind:      store.ResourceKindJob,
				Namespace: ns,
				Name:      *jm.Job.ID,
				Hash:      jm.Hash,
			})
		}
	}

	sort.Slice(b.Inventory, func(i, j int) bool {
		return b.Inventory[i].Key() < b.Inventory[j].Key()
	})
	b.Waves, err = loadWaves(filepath.Join(root, "waves.hcl"), b, eval)
	if err != nil {
		return nil, err
	}
	b.Digest = store.ComputeInventoryDigest(b.Inventory)
	return b, nil
}

func canonicalHash(v any) (string, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

// --- Job Parsing ---

func parseJobFile(path string, opts LoaderOptions) (*JobManifest, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read job file %s: %w", path, err)
	}
	lower := strings.ToLower(path)

	var job *api.Job
	if strings.HasSuffix(lower, ".json") {
		job, err = parseJobJSON(raw)
		if err != nil {
			return nil, fmt.Errorf("parse job JSON %s: %w", path, err)
		}
	} else {
		job, err = parseJobHCL(raw, path, opts)
		if err != nil {
			return nil, fmt.Errorf("parse job HCL %s: %w", path, err)
		}
	}

	if job == nil {
		return nil, fmt.Errorf("no job parsed from %s", path)
	}
	if job.ID == nil || *job.ID == "" {
		if job.Name != nil && *job.Name != "" {
			job.ID = job.Name
		} else {
			return nil, fmt.Errorf("job in %s is missing an ID/name", path)
		}
	}
	if job.Name == nil || *job.Name == "" {
		id := *job.ID
		job.Name = &id
	}
	if job.Namespace == nil || *job.Namespace == "" {
		ns := opts.DefaultNamespace
		if ns == "" {
			ns = "default"
		}
		job.Namespace = &ns
	}
	if opts.DefaultRegion != "" {
		reg := opts.DefaultRegion
		job.Region = &reg
	}

	target := admission.Context{Project: opts.Project, Namespace: *job.Namespace}
	if err := opts.Admission.Apply(target, job); err != nil {
		return nil, fmt.Errorf("admit job in %s: %w", path, err)
	}
	opts.ArtifactPins.Apply(job)
	if err := opts.BinaryVerification.Apply(job); err != nil {
		return nil, fmt.Errorf("configure binary verification in %s: %w", path, err)
	}
	hash, err := canonicalHash(job)
	if err != nil {
		return nil, fmt.Errorf("hash job %s: %w", path, err)
	}
	return &JobManifest{
		File:   path,
		RawHCL: string(raw),
		Job:    job,
		Hash:   hash,
	}, nil
}

func parseJobJSON(data []byte) (*api.Job, error) {
	var wrapper struct {
		Job *api.Job `json:"Job"`
	}
	if err := json.Unmarshal(data, &wrapper); err == nil && wrapper.Job != nil {
		return wrapper.Job, nil
	}
	var direct api.Job
	if err := json.Unmarshal(data, &direct); err != nil {
		return nil, err
	}
	return &direct, nil
}

type hclJobFile struct {
	Job hclJobBlock `hcl:"job,block"`
}

type hclJobBlock struct {
	ID          string            `hcl:"id,label"`
	Name        string            `hcl:"name,optional"`
	Namespace   string            `hcl:"namespace,optional"`
	NodePool    *string           `hcl:"node_pool,optional"`
	Region      string            `hcl:"region,optional"`
	Type        string            `hcl:"type,optional"`
	Priority    *int              `hcl:"priority,optional"`
	Datacenters []string          `hcl:"datacenters,optional"`
	Meta        map[string]string `hcl:"meta,optional"`
	Groups      []hclGroupBlock   `hcl:"group,block"`
}

type hclGroupBlock struct {
	Name  string            `hcl:"name,label"`
	Count *int              `hcl:"count,optional"`
	Meta  map[string]string `hcl:"meta,optional"`
	Tasks []hclTaskBlock    `hcl:"task,block"`
}

type hclTaskBlock struct {
	Name      string             `hcl:"name,label"`
	Driver    string             `hcl:"driver"`
	User      string             `hcl:"user,optional"`
	Env       map[string]string  `hcl:"env,optional"`
	Meta      map[string]string  `hcl:"meta,optional"`
	Config    *hclTaskConfig     `hcl:"config,block"`
	Resources *hclResourcesBlock `hcl:"resources,block"`
}

type hclTaskConfig struct {
	Image   string   `hcl:"image,optional"`
	Command string   `hcl:"command,optional"`
	Args    []string `hcl:"args,optional"`
	Ports   []string `hcl:"ports,optional"`
}

type hclResourcesBlock struct {
	CPU      *int `hcl:"cpu,optional"`
	MemoryMB *int `hcl:"memory,optional"`
}

func parseJobHCL(data []byte, filename string, opts LoaderOptions) (*api.Job, error) {
	parser := hclparse.NewParser()
	file, diags := parser.ParseHCL(data, filename)
	if !diags.HasErrors() {
		var root hclJobFile
		eval := variableContext(opts.Variables)
		decodeDiags := gohcl.DecodeBody(file.Body, eval, &root)
		if !decodeDiags.HasErrors() && root.Job.ID != "" {
			return convertHCLJob(root.Job), nil
		}
		if (len(opts.Variables) > 0 || opts.DefaultRegion != "") && opts.JobParserWithVariables != nil {
			return parseJobWithVariables(data, file, opts)
		}
		if (opts.JobParser == nil || len(opts.Variables) > 0) && decodeDiags.HasErrors() {
			return nil, errors.New(decodeDiags.Error())
		}
	}
	if opts.JobParser != nil {
		// Apply the Application destination before Nomad fills in its defaults.
		return opts.JobParser(string(data), false)
	}
	if diags.HasErrors() {
		return nil, errors.New(diags.Error())
	}
	return nil, fmt.Errorf("unable to parse HCL job in %s", filename)
}

func convertHCLJob(b hclJobBlock) *api.Job {
	id := b.ID
	name := b.Name
	if name == "" {
		name = id
	}
	jobType := b.Type
	if jobType == "" {
		jobType = api.JobTypeService
	}
	job := &api.Job{
		ID:          &id,
		Name:        &name,
		Type:        &jobType,
		NodePool:    b.NodePool,
		Datacenters: b.Datacenters,
		Meta:        b.Meta,
	}
	if b.Namespace != "" {
		ns := b.Namespace
		job.Namespace = &ns
	}
	if b.Region != "" {
		reg := b.Region
		job.Region = &reg
	}
	if b.Priority != nil {
		p := *b.Priority
		job.Priority = &p
	}
	for _, g := range b.Groups {
		gName := g.Name
		count := 1
		if g.Count != nil {
			count = *g.Count
		}
		tg := &api.TaskGroup{
			Name:  &gName,
			Count: &count,
			Meta:  g.Meta,
		}
		for _, t := range g.Tasks {
			task := &api.Task{
				Name:   t.Name,
				Driver: t.Driver,
				User:   t.User,
				Env:    t.Env,
				Meta:   t.Meta,
				Config: make(map[string]any),
			}
			if t.Config != nil {
				if t.Config.Image != "" {
					task.Config["image"] = t.Config.Image
				}
				if t.Config.Command != "" {
					task.Config["command"] = t.Config.Command
				}
				if len(t.Config.Args) > 0 {
					task.Config["args"] = t.Config.Args
				}
				if len(t.Config.Ports) > 0 {
					task.Config["ports"] = t.Config.Ports
				}
			}
			if t.Resources != nil {
				res := &api.Resources{}
				if t.Resources.CPU != nil {
					cpu := *t.Resources.CPU
					res.CPU = &cpu
				}
				if t.Resources.MemoryMB != nil {
					mem := *t.Resources.MemoryMB
					res.MemoryMB = &mem
				}
				task.Resources = res
			}
			tg.Tasks = append(tg.Tasks, task)
		}
		job.TaskGroups = append(job.TaskGroups, tg)
	}
	return job
}

// --- Namespace Parsing ---

type hclNamespaceFile struct {
	Namespace *hclNamespaceBlock `hcl:"namespace,block"`
	Name      string             `hcl:"name,optional"`
	Desc      string             `hcl:"description,optional"`
	Quota     string             `hcl:"quota,optional"`
	Meta      map[string]string  `hcl:"meta,optional"`
}

type hclNamespaceBlock struct {
	Name        string            `hcl:"name,label"`
	Description string            `hcl:"description,optional"`
	Quota       string            `hcl:"quota,optional"`
	Meta        map[string]string `hcl:"meta,optional"`
}

func parseNamespaceFile(path string, eval *hcl.EvalContext) (*NamespaceManifest, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	ext := strings.ToLower(filepath.Ext(path))
	ns := &api.Namespace{}

	switch ext {
	case ".hcl":
		parser := hclparse.NewParser()
		file, diags := parser.ParseHCL(data, path)
		if diags.HasErrors() {
			return nil, fmt.Errorf("parse namespace HCL %s: %s", path, diags.Error())
		}
		var root hclNamespaceFile
		decodeDiags := gohcl.DecodeBody(file.Body, eval, &root)
		if decodeDiags.HasErrors() {
			return nil, fmt.Errorf("decode namespace HCL %s: %s", path, decodeDiags.Error())
		}
		if root.Namespace != nil {
			ns.Name = root.Namespace.Name
			ns.Description = root.Namespace.Description
			ns.Quota = root.Namespace.Quota
			ns.Meta = root.Namespace.Meta
		} else {
			ns.Name = root.Name
			ns.Description = root.Desc
			ns.Quota = root.Quota
			ns.Meta = root.Meta
		}
	case ".json":
		if err := json.Unmarshal(data, ns); err != nil {
			return nil, fmt.Errorf("parse namespace JSON %s: %w", path, err)
		}
	case ".yaml", ".yml":
		var raw struct {
			Name        string            `yaml:"name"`
			Description string            `yaml:"description"`
			Quota       string            `yaml:"quota"`
			Meta        map[string]string `yaml:"meta"`
		}
		if err := yaml.Unmarshal(data, &raw); err != nil {
			return nil, fmt.Errorf("parse namespace YAML %s: %w", path, err)
		}
		ns.Name = raw.Name
		ns.Description = raw.Description
		ns.Quota = raw.Quota
		ns.Meta = raw.Meta
	default:
		return nil, fmt.Errorf("unsupported namespace file %s", path)
	}

	if ns.Name == "" {
		return nil, fmt.Errorf("namespace in %s is missing name", path)
	}
	hash, err := canonicalHash(ns)
	if err != nil {
		return nil, err
	}
	return &NamespaceManifest{File: path, Namespace: ns, Hash: hash}, nil
}

// --- Quota Parsing ---

type hclQuotaFile struct {
	Quota       *hclQuotaBlock  `hcl:"quota,block"`
	Name        string          `hcl:"name,optional"`
	Description string          `hcl:"description,optional"`
	Limits      []hclQuotaLimit `hcl:"limit,block"`
}

type hclQuotaBlock struct {
	Name        string          `hcl:"name,label"`
	Description string          `hcl:"description,optional"`
	Limits      []hclQuotaLimit `hcl:"limit,block"`
}

type hclQuotaLimit struct {
	Region      string            `hcl:"region"`
	RegionLimit hclResourcesBlock `hcl:"region_limit,block"`
}

func parseQuotaFile(path string, eval *hcl.EvalContext) (*QuotaManifest, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	ext := strings.ToLower(filepath.Ext(path))
	q := &api.QuotaSpec{}

	switch ext {
	case ".hcl":
		parser := hclparse.NewParser()
		file, diags := parser.ParseHCL(data, path)
		if diags.HasErrors() {
			return nil, fmt.Errorf("parse quota HCL %s: %s", path, diags.Error())
		}
		var root hclQuotaFile
		decodeDiags := gohcl.DecodeBody(file.Body, eval, &root)
		if decodeDiags.HasErrors() {
			return nil, fmt.Errorf("decode quota HCL %s: %s", path, decodeDiags.Error())
		}
		limits := root.Limits
		if root.Quota != nil {
			q.Name = root.Quota.Name
			q.Description = root.Quota.Description
			limits = root.Quota.Limits
		} else {
			q.Name = root.Name
			q.Description = root.Description
		}
		for _, l := range limits {
			res := &api.QuotaResources{}
			if l.RegionLimit.CPU != nil {
				cpu := *l.RegionLimit.CPU
				res.CPU = &cpu
			}
			if l.RegionLimit.MemoryMB != nil {
				mem := *l.RegionLimit.MemoryMB
				res.MemoryMB = &mem
			}
			q.Limits = append(q.Limits, &api.QuotaLimit{
				Region:      l.Region,
				RegionLimit: res,
			})
		}
	case ".json":
		if err := json.Unmarshal(data, q); err != nil {
			return nil, fmt.Errorf("parse quota JSON %s: %w", path, err)
		}
	case ".yaml", ".yml":
		if err := yaml.Unmarshal(data, q); err != nil {
			return nil, fmt.Errorf("parse quota YAML %s: %w", path, err)
		}
	default:
		return nil, fmt.Errorf("unsupported quota file %s", path)
	}

	if q.Name == "" {
		return nil, fmt.Errorf("quota in %s is missing name", path)
	}
	hash, err := canonicalHash(q)
	if err != nil {
		return nil, err
	}
	return &QuotaManifest{File: path, Quota: q, Hash: hash}, nil
}

// --- Volume Parsing ---

type hclVolumeFile struct {
	Volume       *hclVolumeBlock   `hcl:"volume,block"`
	ID           string            `hcl:"id,optional"`
	Name         string            `hcl:"name,optional"`
	Namespace    string            `hcl:"namespace,optional"`
	Type         string            `hcl:"type,optional"`
	PluginID     string            `hcl:"plugin_id,optional"`
	CapacityMin  int64             `hcl:"capacity_min,optional"`
	CapacityMax  int64             `hcl:"capacity_max,optional"`
	Parameters   map[string]string `hcl:"parameters,optional"`
	Capabilities []hclVolumeCap    `hcl:"capability,block"`
}

type hclVolumeBlock struct {
	ID           string            `hcl:"id,label"`
	Name         string            `hcl:"name,optional"`
	Namespace    string            `hcl:"namespace,optional"`
	Type         string            `hcl:"type,optional"`
	PluginID     string            `hcl:"plugin_id,optional"`
	CapacityMin  int64             `hcl:"capacity_min,optional"`
	CapacityMax  int64             `hcl:"capacity_max,optional"`
	Parameters   map[string]string `hcl:"parameters,optional"`
	Capabilities []hclVolumeCap    `hcl:"capability,block"`
}

type hclVolumeCap struct {
	AccessMode     string `hcl:"access_mode"`
	AttachmentMode string `hcl:"attachment_mode"`
}

func parseVolumeFile(path, defaultNamespace string, eval *hcl.EvalContext) (*VolumeManifest, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	ext := strings.ToLower(filepath.Ext(path))
	vol := &api.CSIVolume{}

	switch ext {
	case ".hcl":
		parser := hclparse.NewParser()
		file, diags := parser.ParseHCL(data, path)
		if diags.HasErrors() {
			return nil, fmt.Errorf("parse volume HCL %s: %s", path, diags.Error())
		}
		var root hclVolumeFile
		decodeDiags := gohcl.DecodeBody(file.Body, eval, &root)
		if decodeDiags.HasErrors() {
			return nil, fmt.Errorf("decode volume HCL %s: %s", path, decodeDiags.Error())
		}
		var caps []hclVolumeCap
		if root.Volume != nil {
			vol.ID = root.Volume.ID
			vol.Name = root.Volume.Name
			vol.Namespace = root.Volume.Namespace
			vol.PluginID = root.Volume.PluginID
			vol.RequestedCapacityMin = root.Volume.CapacityMin
			vol.RequestedCapacityMax = root.Volume.CapacityMax
			vol.Parameters = root.Volume.Parameters
			caps = root.Volume.Capabilities
		} else {
			vol.ID = root.ID
			vol.Name = root.Name
			vol.Namespace = root.Namespace
			vol.PluginID = root.PluginID
			vol.RequestedCapacityMin = root.CapacityMin
			vol.RequestedCapacityMax = root.CapacityMax
			vol.Parameters = root.Parameters
			caps = root.Capabilities
		}
		for _, c := range caps {
			vol.RequestedCapabilities = append(vol.RequestedCapabilities, &api.CSIVolumeCapability{
				AccessMode:     api.CSIVolumeAccessMode(c.AccessMode),
				AttachmentMode: api.CSIVolumeAttachmentMode(c.AttachmentMode),
			})
		}
	case ".json":
		if err := json.Unmarshal(data, vol); err != nil {
			return nil, fmt.Errorf("parse volume JSON %s: %w", path, err)
		}
	case ".yaml", ".yml":
		if err := yaml.Unmarshal(data, vol); err != nil {
			return nil, fmt.Errorf("parse volume YAML %s: %w", path, err)
		}
	default:
		return nil, fmt.Errorf("unsupported volume file %s", path)
	}

	if vol.ID == "" && vol.Name != "" {
		vol.ID = vol.Name
	}
	if vol.Name == "" {
		vol.Name = vol.ID
	}
	if vol.Namespace == "" {
		vol.Namespace = defaultNamespace
	}
	if vol.ID == "" {
		return nil, fmt.Errorf("volume in %s is missing id", path)
	}

	hash, err := canonicalHash(vol)
	if err != nil {
		return nil, err
	}
	return &VolumeManifest{File: path, Volume: vol, Hash: hash}, nil
}

// --- Variable Parsing ---

type hclVariableFile struct {
	Variable  *hclVariableBlock `hcl:"variable,block"`
	Path      string            `hcl:"path,optional"`
	Namespace string            `hcl:"namespace,optional"`
	Items     map[string]string `hcl:"items,optional"`
}

type hclVariableBlock struct {
	Path      string            `hcl:"path,label"`
	Namespace string            `hcl:"namespace,optional"`
	Items     map[string]string `hcl:"items"`
}

func parseVariableFile(path, defaultNamespace string, eval *hcl.EvalContext) (*VariableManifest, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	ext := strings.ToLower(filepath.Ext(path))
	v := &api.Variable{}

	switch ext {
	case ".hcl":
		parser := hclparse.NewParser()
		file, diags := parser.ParseHCL(data, path)
		if diags.HasErrors() {
			return nil, fmt.Errorf("parse variable HCL %s: %s", path, diags.Error())
		}
		var root hclVariableFile
		decodeDiags := gohcl.DecodeBody(file.Body, eval, &root)
		if decodeDiags.HasErrors() {
			return nil, fmt.Errorf("decode variable HCL %s: %s", path, decodeDiags.Error())
		}
		if root.Variable != nil {
			v.Path = root.Variable.Path
			v.Namespace = root.Variable.Namespace
			v.Items = api.VariableItems(root.Variable.Items)
		} else {
			v.Path = root.Path
			v.Namespace = root.Namespace
			v.Items = api.VariableItems(root.Items)
		}
	case ".json":
		if err := json.Unmarshal(data, v); err != nil {
			return nil, fmt.Errorf("parse variable JSON %s: %w", path, err)
		}
	case ".yaml", ".yml":
		var raw struct {
			Path      string            `yaml:"path"`
			Namespace string            `yaml:"namespace"`
			Items     map[string]string `yaml:"items"`
		}
		if err := yaml.Unmarshal(data, &raw); err != nil {
			return nil, fmt.Errorf("parse variable YAML %s: %w", path, err)
		}
		v.Path = raw.Path
		v.Namespace = raw.Namespace
		v.Items = api.VariableItems(raw.Items)
	default:
		return nil, fmt.Errorf("unsupported variable file %s", path)
	}

	if v.Namespace == "" {
		v.Namespace = defaultNamespace
	}
	if v.Path == "" {
		return nil, fmt.Errorf("variable in %s is missing path", path)
	}
	hash, err := canonicalHash(v)
	if err != nil {
		return nil, err
	}
	return &VariableManifest{File: path, Variable: v, Hash: hash}, nil
}
