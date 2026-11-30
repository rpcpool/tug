package webui

import (
	"net/url"

	"github.com/rpcpool/triton/internal/store"
)

func viewMode(mode string) string {
	switch mode {
	case "list", "overview":
		return mode
	}
	return "grid"
}

func viewURL(view dashboardView, mode string) string {
	target := "/applications"
	params := url.Values{}
	if view.Page == "applicationsets" {
		target = "/applicationsets"
		if view.SetName != "" {
			target = "/applicationset"
			params.Set("name", view.SetName)
		}
	} else {
		for key, value := range map[string]string{"q": view.Query, "namespace": view.Namespace, "node_pool": view.NodePool} {
			if value != "" {
				params.Set(key, value)
			}
		}
	}
	if mode != "grid" {
		params.Set("view", mode)
	}
	return (&url.URL{Path: target, RawQuery: params.Encode()}).String()
}

type overviewRow struct {
	Label, Palette string
	Count          int
}
type overviewChart struct {
	Title string
	Rows  []overviewRow
	Total int
}

func summarizeOverview(apps []store.ApplicationStatus) []overviewChart {
	syncCounts := make(map[store.SyncStatusCode]int)
	healthCounts := make(map[store.HealthStatusCode]int)
	for _, app := range apps {
		syncCounts[app.SyncStatus]++
		healthCounts[app.HealthStatus]++
	}
	synced, out := syncCounts[store.SyncStatusSynced], syncCounts[store.SyncStatusOutOfSync]
	healthy, progressing, degraded, missing := healthCounts[store.HealthStatusHealthy], healthCounts[store.HealthStatusProgressing], healthCounts[store.HealthStatusDegraded], healthCounts[store.HealthStatusMissing]
	return []overviewChart{
		{Title: "Sync status", Total: len(apps), Rows: []overviewRow{
			{"Synced", "positive", synced}, {"Out of sync", "attention", out}, {"Unknown", "neutral", len(apps) - synced - out},
		}},
		{Title: "Health", Total: len(apps), Rows: []overviewRow{
			{"Healthy", "positive", healthy}, {"Progressing", "progressing", progressing}, {"Degraded", "negative", degraded}, {"Missing", "negative", missing}, {"Unknown", "neutral", len(apps) - healthy - progressing - degraded - missing},
		}},
	}
}
