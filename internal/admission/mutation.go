package admission

import (
	"bytes"
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	jsonpatch "github.com/evanphx/json-patch/v5"
	"github.com/hashicorp/nomad/api"
)

func decodePatch(raw jsontext.Value) (jsonpatch.Patch, error) {
	if raw.Kind() != '[' {
		return nil, errors.New("patch must be an array")
	}
	patch, err := jsonpatch.DecodePatch(raw)
	if err != nil {
		return nil, err
	}
	for i, operation := range patch {
		path, _ := operation.Path() // DecodePatch checks the required path field.
		if !validPointer(path) {
			return nil, fmt.Errorf("operation %d path must be a JSON Pointer", i+1)
		}
		switch operation.Kind() {
		case "copy", "move":
			from, _ := operation.From()
			if !validPointer(from) {
				return nil, fmt.Errorf("operation %d from must be a JSON Pointer", i+1)
			}
		case "test":
			if _, ok := operation["value"]; !ok {
				return nil, fmt.Errorf("operation %d test requires a value", i+1)
			}
		}
	}
	return patch, nil
}

func validPointer(pointer string) bool {
	if pointer != "" && !strings.HasPrefix(pointer, "/") {
		return false
	}
	for i := strings.IndexByte(pointer, '~'); i >= 0; i = strings.IndexByte(pointer, '~') {
		if i+1 == len(pointer) || (pointer[i+1] != '0' && pointer[i+1] != '1') {
			return false
		}
		pointer = pointer[i+2:]
	}
	return true
}

// Apply updates the job's task groups only after all their patches succeed.
func (c Config) Apply(ctx Context, job *api.Job) error {
	if len(c.mutations) == 0 || job == nil {
		return nil
	}
	var groups []*api.TaskGroup
	sourceJob := sync.OnceValues(func() (any, error) {
		raw, err := json.Marshal(job)
		if err != nil {
			return nil, err
		}
		return decodeTemplateValue(raw)
	})
	for i, group := range job.TaskGroups {
		updated, err := c.applyGroup(ctx, job, group, sourceJob)
		if err != nil {
			return fmt.Errorf("admission job %q group %q: %w", pointerValue(job.ID), pointerValue(group.Name), err)
		}
		if updated != group {
			if groups == nil {
				groups = slices.Clone(job.TaskGroups)
			}
			groups[i] = updated
		}
	}
	if groups != nil {
		job.TaskGroups = groups
	}
	return nil
}

func pointerValue(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func (c Config) applyGroup(ctx Context, job *api.Job, group *api.TaskGroup, sourceJob func() (any, error)) (*api.TaskGroup, error) {
	var data []byte
	applied := false
	for i, rule := range c.mutations {
		if (rule.template == nil && len(rule.patch) == 0) || !rule.match.Matches(ctx, job, group) {
			continue
		}
		var err error
		if data == nil {
			data, err = json.Marshal(group)
			if err != nil {
				return nil, fmt.Errorf("encode task group: %w", err)
			}
		}
		patch, err := rule.render(ctx, sourceJob, data)
		if err != nil {
			return nil, fmt.Errorf("mutation %d: %w", i+1, err)
		}
		if len(patch) == 0 {
			continue
		}
		data, err = patch.ApplyWithOptions(data, &jsonpatch.ApplyOptions{})
		if err != nil {
			return nil, fmt.Errorf("mutation %d: %w", i+1, err)
		}
		applied = true
	}
	if !applied {
		return group, nil
	}
	var updated *api.TaskGroup
	if err := jsonv2.Unmarshal(data, &updated,
		json.DefaultOptionsV1(), jsonv2.MatchCaseInsensitiveNames(false), jsontext.AllowDuplicateNames(false),
		jsonv2.RejectUnknownMembers(true), jsonv2.WithUnmarshalers(driverValues)); err != nil {
		return nil, fmt.Errorf("decode patched task group: %w", err)
	}
	if updated == nil || (updated.Name == nil) != (group.Name == nil) || pointerValue(updated.Name) != pointerValue(group.Name) {
		return nil, errors.New("mutation must preserve the task group name")
	}
	return updated, nil
}

// Keep exact numbers in untyped Nomad driver and scaling configuration.
var driverValues = jsonv2.UnmarshalFunc(decodeExactJSON)

func decodeExactJSON(raw []byte, value *any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	return decoder.Decode(value)
}
