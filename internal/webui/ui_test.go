package webui

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rpcpool/triton/internal/spec"
	"github.com/rpcpool/triton/internal/store"
)

func TestRolloutControlButtons(t *testing.T) {
	for _, tc := range []struct {
		name string
		hold *store.RolloutControl
		want string
		hide string
	}{
		{name: "running", want: "Pause rollout", hide: "Resume rollout"},
		{name: "paused", hold: &store.RolloutControl{State: store.RolloutPaused}, want: "Resume rollout", hide: "Pause rollout"},
		{name: "cancelled", hold: &store.RolloutControl{State: store.RolloutCancelled}, want: "Clear cancellation", hide: "Cancel rollout"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			view := dashboardView{CanSync: true, CanRollback: true, CanRollout: true, sidebarView: sidebarView{CSRFToken: "test-token"}, App: &store.ApplicationStatus{
				Namespace: "default", Application: "example", TargetRevision: "main", RolloutControl: tc.hold,
			}}
			var body bytes.Buffer
			if err := templates.ExecuteTemplate(&body, "detail", view); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(body.String(), tc.want) || strings.Contains(body.String(), tc.hide) ||
				!strings.Contains(body.String(), `name="csrf_token" value="test-token"`) {
				t.Fatalf("unexpected rollout controls: %s", body.String())
			}
		})
	}
}

func TestVersionHistoryAndRollbackPinControls(t *testing.T) {
	view := dashboardView{CanSync: true, CanRollback: true, CanRollout: true, sidebarView: sidebarView{CSRFToken: "test-token"}, App: &store.ApplicationStatus{
		Namespace: "default", Application: "example",
		RevisionOverride: &store.RevisionOverride{Revision: "1111111111111111111111111111111111111111", Actor: "operator"},
		VersionHistory: []store.ApplicationVersion{{
			Revision: "2222222222222222222222222222222222222222", Actor: "operator", Action: "sync",
		}},
	}}
	var body bytes.Buffer
	if err := templates.ExecuteTemplate(&body, "detail", view); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"Rollback active", "Resume configured revision", "Version history", "Deployed by",
		"/application/plan?namespace=default&amp;name=example&amp;revision=2222222222222222222222222222222222222222&amp;action=rollback",
	} {
		if !strings.Contains(body.String(), want) {
			t.Errorf("detail page missing %q", want)
		}
	}
}

func TestDashboardAndFragments(t *testing.T) {
	st := store.NewMemoryStore()
	for _, app := range []store.ApplicationStatus{
		{Application: "inventory-east", Namespace: "default", ApplicationSet: "inventory", SyncStatus: store.SyncStatusSynced, HealthStatus: store.HealthStatusHealthy,
			ManagedResources: []store.ResourceRef{
				{Name: "inventory", Kind: store.ResourceKindJob, Namespace: "payments", NodePool: "fast", Message: "<script>alert(1)</script>"},
				{Name: "reporting", Kind: store.ResourceKindJob, Namespace: "reporting", NodePool: "shared"},
			}},
		{Application: "storefront", Namespace: "production", SyncStatus: store.SyncStatusOutOfSync},
		{Application: "regional-west", Namespace: "production", RegionalDeployment: "regional",
			Message:        "waiting for rollout group canary",
			RolloutControl: &store.RolloutControl{State: store.RolloutPaused, Actor: "operator@example.org"}},
	} {
		if err := st.PutStatus(context.Background(), app); err != nil {
			t.Fatal(err)
		}
	}
	mux := http.NewServeMux()
	Register(mux, st, nil)

	for _, test := range []struct {
		name, url, want, exclude string
		fragment                 bool
		status                   int
	}{
		{"initial", "/applications", "inventory-east", "<script>alert(1)", false, 200},
		{"applications", "/applications", `href="/applications" aria-current="page"`, "<script>alert(1)", false, 200},
		{"search", "/applications?q=INVENTORY", "inventory-east", "storefront", true, 200},
		{"placement", "/applications?namespace=payments&node_pool=fast", "inventory-east", "storefront", true, 200},
		{"different job placement", "/applications?namespace=payments&node_pool=shared", "No applications match", "inventory-east", true, 200},
		{"sets", "/applicationsets", `href="/applicationset?name=inventory"`, "storefront", false, 200},
		{"set detail", "/applicationset?name=inventory", "inventory-east", "storefront", false, 200},
		{"list", "/applications?view=list&node_pool=fast", "<table>", "storefront", false, 200},
		{"overview", "/applications?view=overview", `aria-label="Healthy" max="3" value="1"`, "<table>", true, 200},
		{"set list", "/applicationsets?view=list", "<table>", "<progress", true, 200},
		{"set overview", "/applicationsets?view=overview", "Applications by set", "storefront", true, 200},
		{"detail", "/application?namespace=default&name=inventory-east", "&lt;script&gt;", "<script>alert(1)", true, 200},
		{"detail status labels", "/application?namespace=default&name=inventory-east", "<dt>Sync status</dt>", `class="states"`, true, 200},
		{"rollout held", "/application?namespace=production&name=regional-west", "Rollout Paused · operator@example.org", "Resume rollout", true, 200},
		{"rollout blocker", "/application?namespace=production&name=regional-west", "waiting for rollout group canary", "Pause rollout", true, 200},
		{"missing", "/application?namespace=other&name=inventory-east", "404", "inventory-east", false, 404},
		{"javascript", "/assets/htmx.min.js", "htmx", "404 page not found", false, 200},
	} {
		t.Run(test.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, test.url, nil)
			if test.fragment {
				r.Header.Set("HX-Request-Type", "partial")
			}
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, r)

			body := w.Body.String()
			if w.Code != test.status || !strings.Contains(body, test.want) || strings.Contains(body, test.exclude) {
				t.Fatalf("unexpected %d response, wanted %q and excluded %q", w.Code, test.want, test.exclude)
			}
			if test.fragment && strings.Contains(body, "<!doctype html>") {
				t.Fatal("fragment included the full document")
			}
		})
	}
	t.Run("root redirect", func(t *testing.T) {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/?view=list", nil))
		if w.Code != http.StatusFound || w.Header().Get("Location") != "/applications?view=list" {
			t.Fatalf("root returned %d with location %q", w.Code, w.Header().Get("Location"))
		}
	})
}

func TestAuditTrailRequiresSessionAndFiltersByProject(t *testing.T) {
	ctx := context.Background()
	audit := store.NewMemoryAuditStore()
	for _, event := range []store.AuditEvent{
		{ID: "visible", At: time.Now().UTC(), Actor: "subject-a", ActorName: "alice@example.test", Action: "sync", Project: "commerce", Target: "default/api", Outcome: "accepted"},
		{ID: "hidden", At: time.Now().Add(-time.Second).UTC(), Actor: "subject-b", ActorName: "bob@example.test", Action: "delete", Project: "payroll", Target: "default/payroll", Outcome: "accepted"},
	} {
		if err := audit.AppendAudit(ctx, event); err != nil {
			t.Fatal(err)
		}
	}
	for i := range auditPageSize + 1 {
		event := store.AuditEvent{
			ID: fmt.Sprintf("private-%d", i), At: time.Now().UTC(),
			Actor: "subject-b", Action: "delete", Project: "payroll", Target: "private-payroll", Outcome: "accepted",
		}
		if err := audit.AppendAudit(ctx, event); err != nil {
			t.Fatal(err)
		}
	}
	auth := &OIDC{sessions: map[string]session{
		"session-key": {subject: "subject-a", identity: "alice@example.test", name: "Alice Example", email: "alice@example.test", csrf: "audit-csrf", groups: []string{"commerce-auditors"}, expires: time.Now().Add(time.Hour)},
	}}
	access := Access{Audit: audit, CanReadAudit: func(groups []string) bool {
		return slices.Contains(groups, "commerce-auditors")
	}, CanViewAudit: func(_ context.Context, event store.AuditEvent, groups []string) bool {
		return event.Project == "commerce" && slices.Contains(groups, "commerce-auditors")
	}}
	mux := http.NewServeMux()
	Register(mux, store.NewMemoryStore(), auth, access)
	r := httptest.NewRequest(http.MethodGet, "/audit", nil)
	r.AddCookie(&http.Cookie{Name: auth.cookieName("session"), Value: "session-key"})
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, r)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "alice@example.test") ||
		!strings.Contains(w.Body.String(), `id="account-name">Alice Example</strong>`) ||
		!strings.Contains(w.Body.String(), `href="/audit" aria-current="page"`) ||
		!strings.Contains(w.Body.String(), `name="csrf_token" value="audit-csrf"`) ||
		strings.Contains(w.Body.String(), "bob@example.test") || strings.Contains(w.Body.String(), "private-payroll") ||
		strings.Contains(w.Body.String(), "before=") {
		t.Fatalf("audit visibility returned %d: %s", w.Code, w.Body.String())
	}
	events, err := audit.ListAudit(ctx, time.Time{}, 1, nil)
	if err != nil || len(events) != 1 || events[0].Action != "audit_read" || events[0].Actor != "subject-a" || events[0].ActorName != "alice@example.test" {
		t.Fatalf("audit read lacks authenticated provenance: %+v, %v", events, err)
	}
}

func TestAnonymousReadIsProjectScopedAndReadOnly(t *testing.T) {
	ctx := context.Background()
	status := store.NewMemoryStore()
	for _, app := range []store.ApplicationStatus{
		{Namespace: "default", Application: "public-app", Project: "public", SyncStatus: store.SyncStatusSynced},
		{Namespace: "default", Application: "private-app", Project: "private", SyncStatus: store.SyncStatusSynced},
	} {
		if err := status.PutStatus(ctx, app); err != nil {
			t.Fatal(err)
		}
	}
	audit := store.NewMemoryAuditStore()
	auth := &OIDC{sessions: make(map[string]session)}
	access := Access{
		AnonymousRead: true,
		CanViewAnonymous: func(_ context.Context, status store.ApplicationStatus) bool {
			return status.Application == "public-app"
		},
		Can:   func(context.Context, string, string, spec.ProjectAction, []string) bool { return true },
		Audit: audit,
	}
	mux := http.NewServeMux()
	Register(mux, status, auth, access)

	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/applications", nil))
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "public-app") ||
		strings.Contains(w.Body.String(), "private-app") || strings.Contains(w.Body.String(), "Sync application") ||
		strings.Contains(w.Body.String(), "Sync all applications") ||
		strings.Contains(w.Body.String(), `id="account-panel"`) ||
		!strings.Contains(w.Body.String(), `href="/auth/login"`) {
		t.Fatalf("unexpected anonymous dashboard response (%d): %s", w.Code, w.Body.String())
	}

	w = httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/application?namespace=default&name=private-app", nil))
	if w.Code != http.StatusNotFound {
		t.Fatalf("private application detail returned %d, want 404", w.Code)
	}

	w = httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/audit", nil))
	if w.Code != http.StatusSeeOther || w.Header().Get("Location") != "/auth/login" {
		t.Fatalf("anonymous audit access returned %d with location %q", w.Code, w.Header().Get("Location"))
	}
}
