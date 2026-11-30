package manifest

import (
	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/hashicorp/hcl/v2/hclwrite"
	"github.com/hashicorp/nomad/api"
	"github.com/zclconf/go-cty/cty"
)

func variableContext(variables map[string]string) *hcl.EvalContext {
	values := make(map[string]cty.Value, len(variables))
	for name, value := range variables {
		values[name] = cty.StringVal(value)
	}
	return &hcl.EvalContext{Variables: map[string]cty.Value{"var": cty.ObjectVal(values)}}
}

func parseJobWithVariables(data []byte, file *hcl.File, opts LoaderOptions) (*api.Job, error) {
	// Nomad accepts a variables file and rejects keys the jobspec does not
	// declare. Other manifests in the bundle can use those keys.
	variables := hclwrite.NewEmptyFile()
	for _, block := range file.Body.(*hclsyntax.Body).Blocks {
		if block.Type != "variable" || len(block.Labels) != 1 {
			continue
		}
		name := block.Labels[0]
		if value, ok := opts.Variables[name]; ok {
			variables.Body().SetAttributeValue(name, cty.StringVal(value))
		}
	}
	return opts.JobParserWithVariables(&api.JobsParseRequest{
		JobHCL:    string(data),
		Variables: string(variables.Bytes()),
	})
}
