package webui

import (
	"maps"
	"slices"

	"github.com/rpcpool/triton/internal/store"
)

type applicationSetCard struct {
	Name    string
	Apps    []store.ApplicationStatus
	Synced  int
	Healthy int
}

func collectApplicationSets(statuses []store.ApplicationStatus, declared []string) []applicationSetCard {
	groups := make(map[string]*applicationSetCard)
	for _, name := range declared {
		groups[name] = &applicationSetCard{Name: name}
	}
	for _, status := range statuses {
		if status.ApplicationSet == "" {
			continue
		}
		set := groups[status.ApplicationSet]
		if set == nil {
			set = &applicationSetCard{Name: status.ApplicationSet}
			groups[set.Name] = set
		}
		set.Apps = append(set.Apps, status)
		if status.SyncStatus == store.SyncStatusSynced {
			set.Synced++
		}
		if status.HealthStatus == store.HealthStatusHealthy {
			set.Healthy++
		}
	}
	sets := make([]applicationSetCard, 0, len(groups))
	for _, name := range slices.Sorted(maps.Keys(groups)) {
		sets = append(sets, *groups[name])
	}
	return sets
}
