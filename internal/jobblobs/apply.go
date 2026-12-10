package jobblobs

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"path"
	"regexp"
	"slices"
	"strings"

	"github.com/hashicorp/nomad/api"
)

// MetadataKey holds the job's binary verification requests.
const MetadataKey = "tug.sigstore"

// Nomad's exec driver resolves this path from local/ to the chroot's /bin/sh.
const execShell = "../bin/sh"

const checksumGuard = `printf '%s  %s\n' "$1" "$2" | /bin/sha256sum -c -
binary=$2
shift 2
/bin/chmod 0500 "$binary"
exec "$binary" "$@"`

var fileSegment = regexp.MustCompile(`^[a-zA-Z0-9_.-]+$`)

type request struct {
	Group      string `json:"group"`
	Task       string `json:"task"`
	BinaryPath string `json:"binary_path"`
	BundlePath string `json:"bundle_path"`
	SHA256     string `json:"sha256"`
	Signer     string `json:"signer"`
}

// Apply installs a blocking signature check and runtime checksum guard for each opted-in task.
func (c Config) Apply(job *api.Job) error {
	if job == nil {
		return nil
	}
	raw, enabled := job.Meta[MetadataKey]
	if !enabled {
		return nil
	}
	if c.image == "" {
		return errors.New("tug.sigstore requires configured binary verification")
	}
	var requests []request
	if err := json.Unmarshal([]byte(raw), &requests, json.RejectUnknownMembers(true)); err != nil {
		return errors.New("tug.sigstore must contain a JSON array of binary verification requests")
	}
	if len(requests) == 0 {
		return errors.New("tug.sigstore requires at least one binary verification request")
	}

	updated := make(map[*api.TaskGroup][]*api.Task)
	selected := make(map[[2]string]bool)
	for i, request := range requests {
		if err := request.validate(); err != nil {
			return fmt.Errorf("tug.sigstore request %d: %w", i+1, err)
		}
		key := [2]string{request.Group, request.Task}
		if selected[key] {
			return fmt.Errorf("tug.sigstore repeats group %q task %q", request.Group, request.Task)
		}
		selected[key] = true
		group, err := findGroup(job, request.Group)
		if err != nil {
			return err
		}
		tasks := updated[group]
		if tasks == nil {
			tasks = slices.Clone(group.Tasks)
		}
		main, verifier, index, err := c.prepare(tasks, request)
		if err != nil {
			return fmt.Errorf("tug.sigstore group %q task %q: %w", request.Group, request.Task, err)
		}
		tasks[index] = main
		updated[group] = append(tasks, verifier)
	}

	for group, tasks := range updated {
		group.Tasks = tasks
	}
	return nil
}

func (r request) validate() error {
	if !literalToken(r.Group) || !literalToken(r.Task) || !literalToken(r.Signer) {
		return errors.New("group, task and signer must be nonempty literal names")
	}
	if !localFile(r.BinaryPath) || !localFile(r.BundlePath) {
		return errors.New("binary_path and bundle_path must be literal files under local/")
	}
	if overlaps(r.BinaryPath, r.BundlePath) {
		return errors.New("binary_path and bundle_path must be distinct, nonoverlapping files")
	}
	if !sha256Pattern.MatchString(r.SHA256) {
		return errors.New("sha256 must be a lowercase 64-digit hexadecimal checksum")
	}
	return nil
}

func localFile(file string) bool {
	rest, local := strings.CutPrefix(file, "local/")
	if !local {
		return false
	}
	for _, segment := range strings.Split(rest, "/") {
		if !fileSegment.MatchString(segment) || segment == "." || segment == ".." {
			return false
		}
	}
	return true
}

func overlaps(a, b string) bool {
	return a == b || strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

func findGroup(job *api.Job, name string) (*api.TaskGroup, error) {
	var found *api.TaskGroup
	for _, group := range job.TaskGroups {
		if group == nil || group.Name == nil || *group.Name != name {
			continue
		}
		if found != nil {
			return nil, fmt.Errorf("tug.sigstore group %q is ambiguous", name)
		}
		found = group
	}
	if found == nil {
		return nil, fmt.Errorf("tug.sigstore group %q does not exist", name)
	}
	return found, nil
}

func (c Config) prepare(tasks []*api.Task, r request) (*api.Task, *api.Task, int, error) {
	signer, ok := c.signers[r.Signer]
	if !ok {
		return nil, nil, -1, errors.New("unknown signing identity")
	}
	verifierName := verificationTaskName(r.Task)
	index := -1
	for i, task := range tasks {
		if task == nil {
			continue
		}
		if task.Name == verifierName {
			return nil, nil, -1, fmt.Errorf("verifier task name %q is already in use", verifierName)
		}
		if task.Name == r.Task {
			if index >= 0 {
				return nil, nil, -1, errors.New("task name is ambiguous")
			}
			index = i
		}
	}
	if index < 0 {
		return nil, nil, -1, errors.New("task does not exist")
	}
	task := tasks[index]
	if task.Driver != "exec" || task.Lifecycle != nil {
		return nil, nil, -1, errors.New("binary verification requires an exec task without a lifecycle hook")
	}
	command, _ := task.Config["command"].(string)
	if strings.TrimPrefix(command, "./") != r.BinaryPath {
		return nil, nil, -1, errors.New("task command must directly execute binary_path")
	}
	args, err := taskArgs(task.Config["args"])
	if err != nil {
		return nil, nil, -1, err
	}
	binaryIndex, err := findArtifact(task.Artifacts, r.BinaryPath)
	if err != nil {
		return nil, nil, -1, fmt.Errorf("binary: %w", err)
	}
	bundleIndex, err := findArtifact(task.Artifacts, r.BundlePath)
	if err != nil {
		return nil, nil, -1, fmt.Errorf("bundle: %w", err)
	}
	binary := *task.Artifacts[binaryIndex]
	if err := pinChecksum(&binary, "sha256:"+r.SHA256); err != nil {
		return nil, nil, -1, err
	}

	main := *task
	if main.User == "" {
		main.User = "nobody"
	}
	main.Config = maps.Clone(task.Config)
	main.Config["command"] = execShell
	main.Config["args"] = append([]string{"-ec", checksumGuard, "tug-verify", r.SHA256, "/" + r.BinaryPath}, args...)
	main.Artifacts = slices.Clone(task.Artifacts)
	mainBinary := binary
	mainBinary.Chown = true
	main.Artifacts[binaryIndex] = &mainBinary

	binary.Chown = false
	binary.GetterOptions = maps.Clone(binary.GetterOptions)
	binary.GetterHeaders = maps.Clone(binary.GetterHeaders)
	bundle := *task.Artifacts[bundleIndex]
	bundle.Chown = false
	bundle.GetterOptions = maps.Clone(bundle.GetterOptions)
	bundle.GetterHeaders = maps.Clone(bundle.GetterHeaders)
	verifier := &api.Task{
		Name:      verifierName,
		Driver:    "docker",
		Lifecycle: &api.TaskLifecycle{Hook: api.TaskLifecycleHookPrestart},
		Config: map[string]any{
			"image": c.image,
			"args":  signer.args(r),
		},
		Resources: api.DefaultResources(),
		Artifacts: []*api.TaskArtifact{&binary, &bundle},
	}
	return &main, verifier, index, nil
}

func verificationTaskName(name string) string {
	sum := sha256.Sum256([]byte(name))
	return "tug-verify-" + hex.EncodeToString(sum[:12])
}

func (s signer) args(r request) []string {
	identity := "--certificate-identity=" + s.Identity
	if s.Pattern != "" {
		identity = "--certificate-identity-regexp=" + s.Pattern
	}
	return []string{"verify-blob", "--bundle=/" + r.BundlePath, identity,
		"--certificate-oidc-issuer=" + s.Issuer, "--", "/" + r.BinaryPath}
}

func taskArgs(raw any) ([]string, error) {
	switch args := raw.(type) {
	case nil:
		return nil, nil
	case []string:
		return args, nil
	case []any:
		values := make([]string, len(args))
		for i, arg := range args {
			value, ok := arg.(string)
			if !ok {
				return nil, errors.New("task args must be strings")
			}
			values[i] = value
		}
		return values, nil
	default:
		return nil, errors.New("task args must be strings")
	}
}

func findArtifact(artifacts []*api.TaskArtifact, file string) (int, error) {
	index := -1
	for i, artifact := range artifacts {
		if artifact == nil || artifact.RelativeDest == nil || path.Clean(*artifact.RelativeDest) != file {
			continue
		}
		if index >= 0 || *artifact.RelativeDest != file || artifact.GetterMode == nil || *artifact.GetterMode != "file" {
			return -1, fmt.Errorf("path %q must have exactly one literal mode=file artifact destination", file)
		}
		if artifact.GetterSource == nil || !literalToken(*artifact.GetterSource) ||
			hasInterpolation(artifact.GetterOptions) || hasInterpolation(artifact.GetterHeaders) {
			return -1, fmt.Errorf("path %q requires a literal artifact source, options and headers", file)
		}
		index = i
	}
	if index < 0 {
		return -1, fmt.Errorf("missing mode=file artifact for path %q", file)
	}
	return index, nil
}

func hasInterpolation(values map[string]string) bool {
	for _, value := range values {
		if strings.Contains(value, "${") {
			return true
		}
	}
	return false
}

func pinChecksum(artifact *api.TaskArtifact, checksum string) error {
	if existing, set := artifact.GetterOptions["checksum"]; set && !strings.EqualFold(existing, checksum) {
		return errors.New("binary artifact checksum conflicts with tug.sigstore sha256")
	}
	source, err := url.Parse(*artifact.GetterSource)
	if err != nil {
		return errors.New("invalid binary artifact URL")
	}
	query, err := url.ParseQuery(source.RawQuery)
	if err != nil {
		return errors.New("invalid binary artifact URL query")
	}
	for _, existing := range query["checksum"] {
		if !strings.EqualFold(existing, checksum) {
			return errors.New("binary artifact URL checksum conflicts with tug.sigstore sha256")
		}
	}
	artifact.GetterOptions = maps.Clone(artifact.GetterOptions)
	if artifact.GetterOptions == nil {
		artifact.GetterOptions = make(map[string]string, 1)
	}
	artifact.GetterOptions["checksum"] = checksum
	return nil
}
