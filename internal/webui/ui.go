// Package webui serves the embedded application dashboard.
package webui

import (
	"bytes"
	"cmp"
	"context"
	"embed"
	"html/template"
	"io/fs"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/rpcpool/triton/internal/spec"
	"github.com/rpcpool/triton/internal/store"
)

//go:embed dashboard.html audit.html assets/*
var files embed.FS

var templates = template.Must(template.New("dashboard.html").Funcs(template.FuncMap{
	"applicationURL": func(namespace, name string) string {
		return "/application?" + url.Values{"namespace": {namespace}, "name": {name}}.Encode()
	},
	"applicationSetURL": func(name string) string {
		return "/applicationset?" + url.Values{"name": {name}}.Encode()
	},
	"viewURL":  viewURL,
	"overview": summarizeOverview,
	"setApps": func(sets []applicationSetCard) []store.ApplicationStatus {
		var statuses []store.ApplicationStatus
		for _, set := range sets {
			statuses = append(statuses, set.Apps...)
		}
		return statuses
	},
	"namespaces": func(app store.ApplicationStatus) string { ns, _ := placements(app); return strings.Join(ns, ", ") },
	"nodepools": func(app store.ApplicationStatus) string {
		_, pools := placements(app)
		return strings.Join(pools, ", ")
	},
	"timestamp": func(value time.Time) string {
		if value.IsZero() {
			return "—"
		}
		return value.UTC().Format("Jan 2, 15:04:05 UTC")
	},
	"humanMessage": func(message string) string {
		if strings.Contains(message, "live ownership metadata belongs to another application") {
			return "This resource is already managed by another application. Remove it from this application's manifests or resolve ownership before syncing."
		}
		return message
	},
	"revision": func(value string) string {
		if value == "" {
			return "—"
		}
		if len(value) > 12 {
			return value[:12]
		}
		return value
	},
}).ParseFS(files, "dashboard.html", "audit.html"))

type dashboard struct {
	status store.StatusStore
	auth   *OIDC
	access Access
}

// Access defines project-level authorization for controller HTTP requests.
type Access struct {
	CanView             func(ctx context.Context, status store.ApplicationStatus, groups []string) bool
	CanViewAnonymous    func(ctx context.Context, status store.ApplicationStatus) bool
	Can                 func(ctx context.Context, namespace, name string, action spec.ProjectAction, groups []string) bool
	CanSyncAll          func(context.Context, []string) bool
	CanReadAudit        func([]string) bool
	CanViewAudit        func(context.Context, store.AuditEvent, []string) bool
	Audit               store.AuditStore
	ListApplicationSets func(context.Context) ([]string, error)
	AnonymousRead       bool
}

// FilterStatuses applies the same visibility rules to dashboard and JSON results.
func (a Access) FilterStatuses(r *http.Request, auth *OIDC, statuses []store.ApplicationStatus) []store.ApplicationStatus {
	if auth == nil && !a.AnonymousRead {
		return statuses
	}
	if auth != nil && auth.Identity(r) != "" {
		if a.CanView == nil {
			return statuses
		}
		groups := auth.Groups(r)
		visible := make([]store.ApplicationStatus, 0, len(statuses))
		for _, status := range statuses {
			if a.CanView(r.Context(), status, groups) {
				visible = append(visible, status)
			}
		}
		return visible
	}
	if !a.AnonymousRead || a.CanViewAnonymous == nil {
		return nil
	}
	visible := make([]store.ApplicationStatus, 0, len(statuses))
	for _, status := range statuses {
		if a.CanViewAnonymous(r.Context(), status) {
			visible = append(visible, status.AnonymousStatus())
		}
	}
	return visible
}

type sidebarView struct {
	AccountName  string
	AccountEmail string
	CSRFToken    string
	HasAudit     bool
	OIDCEnabled  bool
	Page         string
}

func (d *dashboard) sidebar(r *http.Request) sidebarView {
	if d.auth == nil {
		return sidebarView{}
	}
	view := sidebarView{OIDCEnabled: true}
	if _, s, ok := d.auth.session(r); ok {
		view.CSRFToken = s.csrf
		view.HasAudit = d.access.Audit != nil && (d.access.CanReadAudit == nil || d.access.CanReadAudit(slices.Clone(s.groups)))
		view.AccountName = cmp.Or(s.name, s.email, "Signed-in account")
		if s.email != view.AccountName {
			view.AccountEmail = s.email
		}
	}
	return view
}

type dashboardView struct {
	sidebarView
	Query       string
	Apps        []store.ApplicationStatus
	App         *store.ApplicationStatus
	Total       int
	Synced      int
	Healthy     int
	OutOfSync   int
	CanSync     bool
	CanRollback bool
	CanRollout  bool
	CanRetain   bool
	CanDelete   bool
	CanSyncAll  bool
	CanSyncApps map[string]bool
	Live        bool
	Namespace   string
	NodePool    string
	Namespaces  []string
	NodePools   []string
	SetName     string
	Sets        []applicationSetCard
	View        string
}

// Register serves the dashboard and embedded assets on the existing controller mux.
func Register(mux *http.ServeMux, status store.StatusStore, auth *OIDC, access ...Access) {
	assets, err := fs.Sub(files, "assets")
	if err != nil {
		panic(err)
	}
	mux.Handle("GET /assets/", http.StripPrefix("/assets/", http.FileServerFS(assets)))

	d := &dashboard{status: status, auth: auth}
	if len(access) != 0 {
		d.access = access[0]
	}
	var handler http.Handler = http.HandlerFunc(d.serve)
	if auth != nil {
		auth.Register(mux)
		if !d.access.AnonymousRead {
			handler = auth.Protect(handler)
		}
	}
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		target := url.URL{Path: "/applications", RawQuery: r.URL.RawQuery}
		http.Redirect(w, r, target.String(), http.StatusFound)
	})
	mux.Handle("GET /applications", handler)
	mux.Handle("GET /application", handler)
	mux.Handle("GET /applicationsets", handler)
	mux.Handle("GET /applicationset", handler)
	if auth != nil && accessAuditAvailable(d.access) {
		mux.Handle("GET /audit", auth.Protect(http.HandlerFunc(d.audit)))
	}
	if changes, ok := status.(statusChanges); ok {
		var events http.Handler = streamStatus(changes, auth, d.access.AnonymousRead, d.access.CanView != nil)
		if auth != nil && !d.access.AnonymousRead {
			events = auth.ProtectAPI(events)
		}
		mux.Handle("GET /events/status", events)
	}
}

func accessAuditAvailable(access Access) bool { return access.Audit != nil }

func (d *dashboard) serve(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.Header().Add("Vary", "HX-Request-Type")

	statuses, err := d.status.ListStatuses(r.Context())
	if err != nil {
		w.Header().Set("HX-Reswap", "none")
		http.Error(w, "Application status is unavailable", http.StatusServiceUnavailable)
		return
	}
	statuses = d.access.FilterStatuses(r, d.auth, statuses)
	slices.SortFunc(statuses, func(a, b store.ApplicationStatus) int {
		return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Application, b.Application))
	})

	view := dashboardView{sidebarView: d.sidebar(r)}
	view.View = viewMode(r.URL.Query().Get("view"))
	_, view.Live = d.status.(statusChanges)
	view.CanSyncApps = make(map[string]bool, len(statuses))
	if d.auth != nil && d.auth.Identity(r) != "" && d.access.Can != nil {
		groups := d.auth.Groups(r)
		view.CanSyncAll = d.access.CanSyncAll != nil && d.access.CanSyncAll(r.Context(), groups)
		for _, app := range statuses {
			allowed := d.access.Can(r.Context(), app.Namespace, app.Application, spec.ActionSync, groups)
			view.CanSyncApps[app.Namespace+"/"+app.Application] = allowed
		}
	}

	name := "page"
	fragment := r.Header.Get("HX-Request-Type") == "partial"
	switch r.URL.Path {
	case "/application":
		view.Page = "applications"
		namespace, application := r.URL.Query().Get("namespace"), r.URL.Query().Get("name")
		for i := range statuses {
			if statuses[i].Namespace == namespace && statuses[i].Application == application {
				view.App = &statuses[i]
				break
			}
		}
		if view.App == nil {
			if fragment {
				w.Header().Set("HX-Redirect", "/applications")
				return
			}
			http.NotFound(w, r)
			return
		}
		if d.auth != nil && d.auth.Identity(r) != "" && d.access.Can != nil {
			groups := d.auth.Groups(r)
			view.CanSync = d.access.Can(r.Context(), namespace, application, spec.ActionSync, groups)
			view.CanRollback = d.access.Can(r.Context(), namespace, application, spec.ActionRollback, groups)
			view.CanRollout = d.access.Can(r.Context(), namespace, application, spec.ActionRollout, groups)
			view.CanRetain = d.access.Can(r.Context(), namespace, application, spec.ActionOrphanRetain, groups)
			view.CanDelete = d.access.Can(r.Context(), namespace, application, spec.ActionOrphanDelete, groups)
		}
		if fragment {
			name = "detail"
		}
	case "/applicationsets", "/applicationset":
		view.Page = "applicationsets"
		var declared []string
		if d.access.ListApplicationSets != nil {
			declared, _ = d.access.ListApplicationSets(r.Context())
		}
		view.Sets = collectApplicationSets(statuses, declared)
		if r.URL.Path == "/applicationset" {
			view.SetName = r.URL.Query().Get("name")
			index := slices.IndexFunc(view.Sets, func(set applicationSetCard) bool { return set.Name == view.SetName })
			if index < 0 {
				if fragment {
					w.Header().Set("HX-Redirect", "/applicationsets")
					return
				}
				http.NotFound(w, r)
				return
			}
			view.Apps = view.Sets[index].Apps
			if fragment {
				name = "set-detail"
			}
		} else if fragment {
			name = "sets"
		}
	default:
		view.Page = "applications"
		view.Query = strings.TrimSpace(r.URL.Query().Get("q"))
		view.Namespace = r.URL.Query().Get("namespace")
		view.NodePool = r.URL.Query().Get("node_pool")
		query := strings.ToLower(view.Query)
		namespaces, pools := make(map[string]struct{}), make(map[string]struct{})
		for _, app := range statuses {
			ns, nodePools := placements(app)
			for _, value := range ns {
				namespaces[value] = struct{}{}
			}
			for _, value := range nodePools {
				pools[value] = struct{}{}
			}
			if !strings.Contains(strings.ToLower(app.Namespace+"/"+app.Application), query) ||
				!matchesPlacement(app, ns, view.Namespace, view.NodePool) {
				continue
			}
			view.Apps = append(view.Apps, app)
			view.Total++
			if app.SyncStatus == store.SyncStatusSynced {
				view.Synced++
			}
			if app.SyncStatus == store.SyncStatusOutOfSync {
				view.OutOfSync++
			}
			if app.HealthStatus == store.HealthStatusHealthy {
				view.Healthy++
			}
		}
		if view.Namespace != "" {
			namespaces[view.Namespace] = struct{}{}
		}
		if view.NodePool != "" {
			pools[view.NodePool] = struct{}{}
		}
		view.Namespaces = slices.Sorted(maps.Keys(namespaces))
		view.NodePools = slices.Sorted(maps.Keys(pools))
		if fragment {
			name = "dashboard"
		}
	}
	var html bytes.Buffer
	if err := templates.ExecuteTemplate(&html, name, view); err != nil {
		w.Header().Set("HX-Reswap", "none")
		http.Error(w, "Dashboard rendering failed", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = html.WriteTo(w)
}
