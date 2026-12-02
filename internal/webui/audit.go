package webui

import (
	"crypto/rand"
	"net/http"
	"net/url"
	"time"

	"github.com/rpcpool/triton/internal/store"
)

const auditPageSize = 100

type auditView struct {
	sidebarView
	Events []store.AuditEvent
	Before string
	Next   string
	Error  string
}

func (d *dashboard) audit(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; style-src 'self'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Referrer-Policy", "no-referrer")
	if d.access.Audit == nil {
		http.NotFound(w, r)
		return
	}
	sidebar := d.sidebar(r)
	if !sidebar.HasAudit {
		http.Error(w, "audit access is required", http.StatusForbidden)
		return
	}
	groups := d.auth.Groups(r)
	var before time.Time
	if raw := r.URL.Query().Get("before"); raw != "" {
		var err error
		before, err = time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			http.Error(w, "invalid audit cursor", http.StatusBadRequest)
			return
		}
	}
	visible := func(event store.AuditEvent) bool {
		return d.access.CanViewAudit == nil || d.access.CanViewAudit(r.Context(), event, groups)
	}
	events, err := d.access.Audit.ListAudit(r.Context(), before, auditPageSize+1, visible)
	if err != nil {
		http.Error(w, "Audit history is unavailable", http.StatusServiceUnavailable)
		return
	}
	var next string
	if len(events) > auditPageSize {
		events = events[:auditPageSize]
		next = "/audit?" + url.Values{"before": {events[len(events)-1].At.Format(time.RFC3339Nano)}}.Encode()
	}
	if err := d.access.Audit.AppendAudit(r.Context(), store.AuditEvent{
		ID: rand.Text(), At: time.Now().UTC(), Actor: d.auth.Subject(r), ActorName: d.auth.Identity(r),
		Action: "audit_read", Target: "audit trail", Outcome: "accepted",
	}); err != nil {
		http.Error(w, "Audit history is unavailable", http.StatusServiceUnavailable)
		return
	}
	view := auditView{sidebarView: sidebar, Events: events, Next: next}
	view.Page = "audit"
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := templates.ExecuteTemplate(w, "audit-page", view); err != nil {
		return
	}
}
