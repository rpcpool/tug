// Package admission applies trusted policy to rendered Nomad jobs.
package admission

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"

	jsonpatch "github.com/evanphx/json-patch/v5"
	"github.com/hashicorp/nomad/api"
)

// Context identifies the application project and target namespace.
type Context struct {
	Project   string
	Namespace string
}

// Match selects task groups by exact name. Empty fields match any value.
type Match struct {
	Project   string `json:"project,omitempty"`
	Namespace string `json:"namespace,omitempty"`
	Job       string `json:"job,omitempty"`
	Group     string `json:"group,omitempty"`
}

func (m Match) matchesTarget(ctx Context) bool {
	return (m.Project == "" || m.Project == ctx.Project) && (m.Namespace == "" || m.Namespace == ctx.Namespace)
}

// Matches reports whether the selector applies to a rendered task group.
func (m Match) Matches(ctx Context, job *api.Job, group *api.TaskGroup) bool {
	return job != nil && group != nil && m.matchesTarget(ctx) &&
		(m.Job == "" || (job.ID != nil && m.Job == *job.ID)) &&
		(m.Group == "" || (group.Name != nil && m.Group == *group.Name))
}

// Config holds the validated admission rules. Its zero value disables admission.
type Config struct {
	mutations  []mutation
	images     []ImageRule
	cosignPath string
	digest     string
}

type mutation struct {
	match Match
	patch jsonpatch.Patch
}

type configDocument struct {
	Mutations []mutationDocument `json:"mutations,omitempty"`
	Images    []ImageRule        `json:"cosign_images,omitempty"`
}

type mutationDocument struct {
	Match Match          `json:"match"`
	Patch jsontext.Value `json:"patch"`
}

// Parse loads a JSON document from trusted controller configuration.
func Parse(raw string) (Config, error) {
	var document *configDocument
	if err := jsonv2.Unmarshal([]byte(raw), &document, jsonv2.RejectUnknownMembers(true)); err != nil {
		return Config{}, fmt.Errorf("parse admission config: %w", err)
	}
	if document == nil {
		return Config{}, errors.New("admission config must be a JSON object")
	}
	if len(document.Mutations) == 0 && len(document.Images) == 0 {
		return Config{}, nil
	}

	config := Config{images: document.Images}
	for i := range document.Mutations {
		rule := &document.Mutations[i]
		if err := rule.Patch.Format(jsontext.ReorderRawObjects(true)); err != nil {
			return Config{}, fmt.Errorf("admission mutation %d patch: %w", i+1, err)
		}
		patch, err := decodePatch(rule.Patch)
		if err != nil {
			return Config{}, fmt.Errorf("admission mutation %d patch: %w", i+1, err)
		}
		config.mutations = append(config.mutations, mutation{match: rule.Match, patch: patch})
	}
	for i, rule := range config.images {
		if err := rule.validate(); err != nil {
			return Config{}, fmt.Errorf("admission Cosign image rule %d: %w", i+1, err)
		}
	}
	canonical, err := jsonv2.Marshal(document, jsonv2.Deterministic(true))
	if err != nil {
		return Config{}, fmt.Errorf("hash admission config: %w", err)
	}
	digest := sha256.Sum256(canonical)
	config.digest = hex.EncodeToString(digest[:])
	return config, nil
}

// Digest identifies the effective configuration. The empty string means disabled.
func (c Config) Digest() string { return c.digest }

// ChecksImages reports whether any image verification rules are configured.
func (c Config) ChecksImages() bool { return len(c.images) > 0 }

// ChecksImagesFor reports whether image rules can apply to the target.
func (c Config) ChecksImagesFor(target Context) bool {
	for _, rule := range c.images {
		if rule.Match.matchesTarget(target) {
			return true
		}
	}
	return false
}
