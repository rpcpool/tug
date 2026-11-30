package manifest

import (
	"fmt"
	"math/big"
	"os"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/rpcpool/triton/internal/store"
	"github.com/zclconf/go-cty/cty"
)

func loadWaves(path string, bundle *Bundle, eval *hcl.EvalContext) (map[string]int, error) {
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read sync waves %s: %w", path, err)
	}
	file, diags := hclsyntax.ParseConfig(data, path, hcl.InitialPos)
	if diags.HasErrors() {
		return nil, fmt.Errorf("parse sync waves: %s", diags.Error())
	}
	content, diags := file.Body.Content(&hcl.BodySchema{
		Attributes: []hcl.AttributeSchema{{Name: "waves", Required: true}},
	})
	if diags.HasErrors() {
		return nil, fmt.Errorf("decode sync waves: %s", diags.Error())
	}
	items, diags := hcl.ExprMap(content.Attributes["waves"].Expr)
	if diags.HasErrors() {
		return nil, fmt.Errorf("waves must be a map of resource keys to integers: %s", diags.Error())
	}

	resources := make(map[string]bool, len(bundle.Inventory))
	for _, ref := range bundle.Inventory {
		key := ref.Key()
		if resources[key] {
			return nil, fmt.Errorf("%s: duplicate manifest resource %q", path, key)
		}
		resources[key] = true
	}
	hooks := make(map[string]bool, len(bundle.Hooks))
	for _, hook := range bundle.Hooks {
		ref := store.ResourceRef{Kind: store.ResourceKindJob, Namespace: *hook.Job.Namespace, Name: *hook.Job.ID}
		hooks[ref.Key()] = true
	}

	waves := make(map[string]int, len(items))
	// Validate individual entries because evaluating the whole object first
	// would discard repeated keys.
	for _, item := range items {
		keyValue, diags := item.Key.Value(eval)
		if diags.HasErrors() {
			return nil, fmt.Errorf("decode sync wave key: %s", diags.Error())
		}
		if keyValue.Type() != cty.String || keyValue.IsNull() || !keyValue.IsKnown() {
			return nil, fmt.Errorf("%s: sync wave key must be a resource key string", item.Key.Range())
		}
		key := keyValue.AsString()
		if _, exists := waves[key]; exists {
			return nil, fmt.Errorf("%s: duplicate sync wave key %q", item.Key.Range(), key)
		}
		if !resources[key] {
			if hooks[key] {
				return nil, fmt.Errorf("%s: sync wave key %q refers to a deploy hook", item.Key.Range(), key)
			}
			return nil, fmt.Errorf("%s: unknown sync wave resource %q", item.Key.Range(), key)
		}
		value, diags := item.Value.Value(eval)
		if diags.HasErrors() {
			return nil, fmt.Errorf("decode sync wave for %q: %s", key, diags.Error())
		}
		if value.Type() != cty.Number || value.IsNull() || !value.IsKnown() {
			return nil, fmt.Errorf("%s: sync wave for %q must be an integer", item.Value.Range(), key)
		}
		number, accuracy := value.AsBigFloat().Int64()
		if accuracy != big.Exact || int64(int(number)) != number {
			return nil, fmt.Errorf("%s: sync wave for %q must be an integer in range", item.Value.Range(), key)
		}
		waves[key] = int(number)
	}
	return waves, nil
}
