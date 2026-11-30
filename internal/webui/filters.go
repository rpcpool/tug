package webui

import (
	"maps"
	"slices"

	"github.com/rpcpool/triton/internal/store"
)

func placements(app store.ApplicationStatus) (namespaces, nodePools []string) {
	ns, pools := make(map[string]struct{}), make(map[string]struct{})
	fallback := defaultNamespace(app)
	for _, ref := range app.ManagedResources {
		switch ref.Kind {
		case store.ResourceKindNamespace:
			ns[ref.Name] = struct{}{}
		case store.ResourceKindQuota:
		default:
			namespace := ref.Namespace
			if namespace == "" {
				namespace = fallback
			}
			if namespace != "" {
				ns[namespace] = struct{}{}
			}
		}
		if ref.Kind == store.ResourceKindJob && ref.NodePool != "" {
			pools[ref.NodePool] = struct{}{}
		}
	}
	if len(ns) == 0 && fallback != "" {
		ns[fallback] = struct{}{}
	}
	return slices.Sorted(maps.Keys(ns)), slices.Sorted(maps.Keys(pools))
}

func matchesPlacement(app store.ApplicationStatus, available []string, namespace, pool string) bool {
	if pool == "" {
		return namespace == "" || slices.Contains(available, namespace)
	}
	for _, ref := range app.ManagedResources {
		actual := ref.Namespace
		if actual == "" {
			actual = defaultNamespace(app)
		}
		if ref.Kind == store.ResourceKindJob && ref.NodePool == pool &&
			(namespace == "" || actual == namespace) {
			return true
		}
	}
	return false
}

func defaultNamespace(app store.ApplicationStatus) string {
	if app.DestinationNamespace != "" {
		return app.DestinationNamespace
	}
	return app.Namespace
}
