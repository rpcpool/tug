package spec

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
)

type Rollout struct {
	Groups      []RolloutGroup `json:"groups" yaml:"groups" hcl:"group,block"`
	Fingerprint string         `json:"-" yaml:"-"`
}

type RolloutGroup struct {
	Name        string   `json:"name" yaml:"name" hcl:"name,label"`
	Regions     []string `json:"regions" yaml:"regions" hcl:"regions"`
	MaxParallel int      `json:"max_parallel,omitempty" yaml:"max_parallel,omitempty" hcl:"max_parallel,optional"`
}

func (s regionalDeployment) attachRollout(apps []Application) error {
	if s.Rollout == nil {
		return nil
	}
	rollout := Rollout{Groups: slices.Clone(s.Rollout.Groups)}
	expected := make(map[string]bool, len(apps))
	for _, app := range apps {
		expected[app.Destination.Region] = true
	}
	seen := make(map[string]bool)
	for i := range rollout.Groups {
		group := &rollout.Groups[i]
		if group.Name == "" || seen[group.Name] || len(group.Regions) == 0 || group.MaxParallel < 0 || group.MaxParallel > len(group.Regions) {
			return fmt.Errorf("regional deployment %q has invalid rollout group %q", s.Name, group.Name)
		}
		seen[group.Name] = true
		if group.MaxParallel == 0 {
			group.MaxParallel = 1
		}
		for _, region := range group.Regions {
			if !expected[region] {
				return fmt.Errorf("regional deployment %q has unknown or repeated rollout region %q", s.Name, region)
			}
			delete(expected, region)
		}
	}
	if len(expected) > 0 {
		return fmt.Errorf("regional deployment %q rollout must include each target", s.Name)
	}
	data, _ := json.Marshal(struct {
		Apps   []Application
		Groups []RolloutGroup
	}{apps, rollout.Groups})
	sum := sha256.Sum256(data)
	rollout.Fingerprint = hex.EncodeToString(sum[:])
	for i := range apps {
		apps[i].Rollout = &rollout
	}
	return nil
}
