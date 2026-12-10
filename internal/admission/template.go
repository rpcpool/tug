package admission

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"text/template"

	jsonpatch "github.com/evanphx/json-patch/v5"
)

const maxRenderedPatchBytes = 1 << 20

type templateInput struct {
	Job     any
	Group   any
	Context Context
}

func parsePatchTemplate(raw jsontext.Value) (jsontext.Value, *template.Template, error) {
	var source string
	if raw.Kind() != '"' || jsonv2.Unmarshal(raw, &source) != nil || strings.TrimSpace(source) == "" {
		return nil, nil, errors.New("patch_template must be a nonempty string")
	}
	compiled, err := template.New("patch_template").Option("missingkey=error").Funcs(template.FuncMap{
		"json": func(value any) (string, error) {
			data, err := json.Marshal(value)
			return string(data), err
		},
		"fromJSON": func(input string) (any, error) {
			return decodeTemplateValue([]byte(input))
		},
		"regexMatch": regexp.MatchString,
		"sha256sum": func(value string) string {
			sum := sha256.Sum256([]byte(value))
			return hex.EncodeToString(sum[:])
		},
		"fail": func(message string) (string, error) {
			return "", errors.New(message)
		},
	}).Parse(source)
	if err != nil {
		return nil, nil, fmt.Errorf("parse patch_template: %w", err)
	}
	canonical, err := jsonv2.Marshal(source)
	return canonical, compiled, err
}

func decodeTemplateValue(raw []byte) (any, error) {
	if !jsontext.Value(raw).IsValid() {
		return nil, errors.New("expected one valid JSON value with unique keys")
	}
	var value any
	if err := decodeExactJSON(raw, &value); err != nil {
		return nil, err
	}
	return value, nil
}

type renderedPatch struct {
	data bytes.Buffer
}

func (p *renderedPatch) Write(data []byte) (int, error) {
	if len(data) > maxRenderedPatchBytes-p.data.Len() {
		return 0, errors.New("rendered patch exceeds 1 MiB")
	}
	return p.data.Write(data)
}

func (m mutation) render(ctx Context, sourceJob func() (any, error), groupJSON []byte) (jsonpatch.Patch, error) {
	if m.template == nil {
		return m.patch, nil
	}
	job, err := sourceJob()
	if err != nil {
		return nil, fmt.Errorf("encode source job for patch_template: %w", err)
	}
	group, err := decodeTemplateValue(groupJSON)
	if err != nil {
		return nil, fmt.Errorf("decode task group for patch_template: %w", err)
	}
	var output renderedPatch
	if err := m.template.Execute(&output, templateInput{Job: job, Group: group, Context: ctx}); err != nil {
		return nil, fmt.Errorf("render patch_template: %w", err)
	}
	raw := jsontext.Value(output.data.Bytes())
	if !raw.IsValid() {
		return nil, errors.New("patch_template must render one valid JSON value with unique keys")
	}
	return decodePatch(raw)
}
