package main

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"errors"
	"html/template"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/rpcpool/triton/internal/operator"
	"github.com/rpcpool/triton/internal/reconciler"
	"github.com/rpcpool/triton/internal/spec"
	"github.com/rpcpool/triton/internal/store"
	"github.com/rpcpool/triton/internal/webui"
)

type deploymentHTTP struct {
	rec     *reconciler.ApplicationReconciler
	enqueue func(operator.Key)
	access  webui.Access
	audit   store.AuditStore
}

func (d *deploymentHTTP) configureAccess(anonymousRead bool) {
	policy := d.rec.Projects
	d.access.AnonymousRead = anonymousRead
	d.access.Can = d.authorize
	if policy.Configured() {
		d.access.CanSyncAll = d.canSyncAll
		d.access.CanView = func(ctx context.Context, status store.ApplicationStatus, groups []string) bool {
			return d.canViewStatus(ctx, status, groups, false)
		}
	}
	if anonymousRead {
		d.access.CanViewAnonymous = func(ctx context.Context, status store.ApplicationStatus) bool {
			return d.canViewStatus(ctx, status, nil, true)
		}
	}
	d.access.Audit = d.audit
	d.access.CanReadAudit = func(groups []string) bool {
		return policy.AllowsAny(spec.ActionAuditRead, groups)
	}
	d.access.CanViewAudit = func(_ context.Context, event store.AuditEvent, groups []string) bool {
		return !policy.Configured() || (event.Project != "" && policy.Allows(event.Project, spec.ActionAuditRead, groups))
	}
}

func (d *deploymentHTTP) recordAudit(auth *webui.OIDC, r *http.Request, action, project, target, revision, operationID, outcome string) error {
	if d.audit == nil {
		return errors.New("audit store is unavailable")
	}
	actor, actorName := auth.Subject(r), auth.Identity(r)
	if actor == "" {
		actor = actorName
	}
	return d.audit.AppendAudit(r.Context(), store.AuditEvent{
		ID: rand.Text(), At: time.Now().UTC(), Actor: actor, ActorName: actorName,
		Action: action, Project: project, Target: target, Revision: revision,
		OperationID: operationID, Outcome: outcome,
	})
}

type catalogKey struct{}

func (d *deploymentHTTP) withCatalog(next http.Handler) http.Handler {
	if !d.rec.Projects.Configured() {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		catalog := sync.OnceValues(func() ([]spec.Application, error) { return d.rec.Apps.ListApplications(r.Context()) })
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), catalogKey{}, catalog)))
	})
}

func loadCatalog(ctx context.Context) ([]spec.Application, error) {
	load, ok := ctx.Value(catalogKey{}).(func() ([]spec.Application, error))
	if !ok {
		return nil, errors.New("application catalog is unavailable")
	}
	return load()
}

func (d *deploymentHTTP) canSyncAll(ctx context.Context, groups []string) bool {
	apps, err := loadCatalog(ctx)
	if err != nil || len(apps) == 0 {
		return false
	}
	for _, app := range apps {
		app.ApplyDefaults()
		if d.rec.Projects.ValidateApplication(app) != nil || !d.rec.Projects.Allows(app.Project, spec.ActionSync, groups) {
			return false
		}
	}
	return true
}

func (d *deploymentHTTP) projectForAccess(ctx context.Context, ns, name string) string {
	if !validAppKey(ns) || !validAppKey(name) {
		return ""
	}
	apps, err := loadCatalog(ctx)
	if err != nil {
		return ""
	}
	for _, app := range apps {
		app.ApplyDefaults()
		if app.Namespace == ns && app.Name == name {
			if d.rec.Projects.ValidateApplication(app) != nil {
				return ""
			}
			return app.Project
		}
	}
	if d.rec.Store != nil {
		status, err := d.rec.Store.GetStatus(ctx, ns, name)
		if err == nil && status != nil && (status.Orphaned || status.Retained) {
			return status.Project
		}
	}
	return ""
}

func (d *deploymentHTTP) authorize(ctx context.Context, ns, name string, action spec.ProjectAction, groups []string) bool {
	if !d.rec.Projects.Configured() {
		return action == spec.ActionView
	}
	project := d.projectForAccess(ctx, ns, name)
	return project != "" && d.rec.Projects.Allows(project, action, groups)
}

func (d *deploymentHTTP) canViewStatus(ctx context.Context, status store.ApplicationStatus, groups []string, anonymous bool) bool {
	project := d.projectForAccess(ctx, status.Namespace, status.Application)
	if project == "" || !status.ProjectMatches(project) {
		return false
	}
	if anonymous {
		return d.rec.Projects.CanAnonymousView(project)
	}
	return d.rec.Projects.Allows(project, spec.ActionView, groups)
}

func operationActor(auth *webui.OIDC, r *http.Request, project string) reconciler.OperationActor {
	return reconciler.OperationActor{Subject: auth.Subject(r), Name: auth.Identity(r), Project: project, Groups: auth.Groups(r)}
}

func validAppKey(s string) bool {
	return s != "" && s != "." && s != ".." && !strings.ContainsAny(s, "/\\\x00")
}

func hasSuccessfulApplicationVersion(history []store.ApplicationVersion, revision string) bool {
	if revision == "" {
		return false
	}
	for _, version := range history {
		if version.Revision == revision {
			return true
		}
	}
	return false
}

func (d *deploymentHTTP) register(mux *http.ServeMux, auth *webui.OIDC) {
	if auth == nil {
		return
	}
	mux.Handle("POST /applications/sync", auth.ProtectAPI(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, 8<<10)
		if r.ParseForm() != nil || !validCSRF(auth, r) {
			http.Error(w, "invalid operation token", http.StatusForbidden)
			return
		}
		groups := auth.Groups(r)
		ns, name := r.PostForm.Get("namespace"), r.PostForm.Get("name")
		if ns != "" || name != "" {
			if !validAppKey(ns) || !validAppKey(name) || !d.authorize(r.Context(), ns, name, spec.ActionSync, groups) {
				project := ""
				if validAppKey(ns) && validAppKey(name) {
					project = d.projectForAccess(r.Context(), ns, name)
				}
				_ = d.recordAudit(auth, r, "sync", project, ns+"/"+name, r.PostForm.Get("revision"), "", "denied")
				http.NotFound(w, r)
				return
			}
			app, err := d.rec.Apps.GetApplication(r.Context(), ns, name)
			if err != nil || app == nil {
				http.NotFound(w, r)
				return
			}
			app.ApplyDefaults()
			if !d.rec.Projects.Allows(app.Project, spec.ActionSync, groups) {
				http.NotFound(w, r)
				return
			}
			plan, err := d.rec.Plan(r.Context(), *app)
			if errors.Is(err, reconciler.ErrOperationDenied) {
				http.NotFound(w, r)
				return
			}
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadGateway)
				return
			}
			if plan.HasBlockingJobChecks() {
				http.Error(w, "Job checks blocked this sync. Open the deployment preview for details.", http.StatusConflict)
				return
			}
			if err = d.recordAudit(auth, r, "sync", app.Project, ns+"/"+name, plan.Revision, "", "requested"); err != nil {
				http.Error(w, "Audit history is unavailable", http.StatusServiceUnavailable)
				return
			}
			op, queueErr := d.rec.QueueSync(r.Context(), ns, name, plan.Revision, reconciler.ConfigurationDigest(*app), operationActor(auth, r, app.Project))
			err = queueErr
			if err != nil {
				_ = d.recordAudit(auth, r, "sync", app.Project, ns+"/"+name, plan.Revision, "", "failed")
				http.Error(w, err.Error(), http.StatusConflict)
				return
			}
			if err := d.recordAudit(auth, r, "sync", app.Project, ns+"/"+name, plan.Revision, op.ID, "accepted"); err != nil {
				http.Error(w, "Audit history is unavailable", http.StatusServiceUnavailable)
				return
			}
			d.enqueue(operator.Key{Kind: reconciler.KindApplication, Namespace: ns, Name: name})
			url := "/application?" + url.Values{"namespace": {ns}, "name": {name}}.Encode()
			http.Redirect(w, r, url, http.StatusSeeOther)
			return
		}
		apps, err := d.rec.Apps.ListApplications(r.Context())
		if err != nil {
			http.Error(w, "Application catalog is unavailable", http.StatusBadGateway)
			return
		}
		if !d.rec.Projects.AllowsAny(spec.ActionSync, groups) {
			_ = d.recordAudit(auth, r, "global-sync", "", "all applications", "", "", "denied")
			http.Error(w, "sync access is required for every application", http.StatusForbidden)
			return
		}
		for _, app := range apps {
			app.ApplyDefaults()
			if d.rec.Projects.ValidateApplication(app) != nil || !d.rec.Projects.Allows(app.Project, spec.ActionSync, groups) {
				_ = d.recordAudit(auth, r, "global-sync", app.Project, app.KeyName(), "", "", "denied")
				http.Error(w, "sync access is required for every application", http.StatusForbidden)
				return
			}
		}
		if len(apps) == 0 {
			if err := d.recordAudit(auth, r, "global-sync", "", "all applications", "", "", "accepted"); err != nil {
				http.Error(w, "Audit history is unavailable", http.StatusServiceUnavailable)
				return
			}
		}
		for _, app := range apps {
			app.ApplyDefaults()
			if err := d.recordAudit(auth, r, "global-sync", app.Project, app.Namespace+"/"+app.Name, "", "", "accepted"); err != nil {
				http.Error(w, "Audit history is unavailable", http.StatusServiceUnavailable)
				return
			}
		}
		for _, app := range apps {
			d.enqueue(operator.Key{Kind: reconciler.KindApplication, Namespace: app.Namespace, Name: app.Name})
		}
		http.Redirect(w, r, "/applications", http.StatusSeeOther)
	})))
	mux.Handle("GET /application/plan", auth.Protect(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query()
		ns, name := query.Get("namespace"), query.Get("name")
		action, revision := query.Get("action"), query.Get("revision")
		if action == "" {
			action = "sync"
		}
		permission, valid := spec.OperationAction(action)
		if !valid || (action != "sync" && action != "rollback" && action != "track") {
			http.Error(w, "unknown plan action", http.StatusBadRequest)
			return
		}
		groups := auth.Groups(r)
		if !d.authorize(r.Context(), ns, name, permission, groups) {
			_ = d.recordAudit(auth, r, "plan_"+action, d.projectForAccess(r.Context(), ns, name), ns+"/"+name, revision, "", "denied")
			http.NotFound(w, r)
			return
		}
		app, err := d.rec.Apps.GetApplication(r.Context(), ns, name)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		if app == nil {
			http.NotFound(w, r)
			return
		}
		app.ApplyDefaults()
		if d.rec.Projects.ValidateApplication(*app) != nil || !d.rec.Projects.Allows(app.Project, permission, groups) {
			http.NotFound(w, r)
			return
		}
		var report *reconciler.PlanReport
		if action == "rollback" {
			if d.rec.Store == nil {
				http.NotFound(w, r)
				return
			}
			status, statusErr := d.rec.Store.GetStatus(r.Context(), ns, name)
			if statusErr != nil || status == nil || !status.ProjectMatches(app.Project) || !hasSuccessfulApplicationVersion(status.VersionHistory, revision) {
				http.NotFound(w, r)
				return
			}
			report, err = d.rec.PlanRevision(r.Context(), *app, revision)
		} else if action == "track" {
			report, err = d.rec.PlanConfigured(r.Context(), *app)
		} else {
			report, err = d.rec.Plan(r.Context(), *app)
		}
		if errors.Is(err, reconciler.ErrOperationDenied) {
			http.NotFound(w, r)
			return
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		if err := d.recordAudit(auth, r, "plan_"+action, app.Project, ns+"/"+name, report.Revision, "", "accepted"); err != nil {
			http.Error(w, "Audit history is unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; style-src 'self'; form-action 'self'; frame-ancestors 'none'")
		_ = deploymentPreview.Execute(w, struct {
			Report              *reconciler.PlanReport
			CSRF, Configuration string
			CanDeploy           bool
			Action              string
		}{report, auth.CSRFToken(r), reconciler.ConfigurationDigest(*app), report.Revision != "local" && !report.HasBlockingJobChecks(), action})
	})))
	mux.Handle("POST /application/operation", auth.ProtectAPI(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, 8<<10)
		if r.ParseForm() != nil || !validCSRF(auth, r) {
			http.Error(w, "invalid operation token", http.StatusForbidden)
			return
		}
		ns, name := r.PostForm.Get("namespace"), r.PostForm.Get("name")
		action := r.PostForm.Get("action")
		permission, valid := spec.OperationAction(action)
		if !valid {
			http.Error(w, "unknown operation", http.StatusBadRequest)
			return
		}
		project := d.projectForAccess(r.Context(), ns, name)
		actor := operationActor(auth, r, project)
		if !d.authorize(r.Context(), ns, name, permission, actor.Groups) {
			_ = d.recordAudit(auth, r, action, project, ns+"/"+name, r.PostForm.Get("revision"), "", "denied")
			http.NotFound(w, r)
			return
		}
		var err error
		revision := r.PostForm.Get("revision")
		if err = d.recordAudit(auth, r, action, project, ns+"/"+name, revision, "", "requested"); err != nil {
			http.Error(w, "Audit history is unavailable", http.StatusServiceUnavailable)
			return
		}
		operationID := ""
		switch action {
		case "sync":
			var op *store.SyncOperation
			op, err = d.rec.QueueSync(r.Context(), ns, name, revision, r.PostForm.Get("configuration"), actor)
			if op != nil {
				operationID = op.ID
			}
		case "rollback":
			var op *store.SyncOperation
			op, err = d.rec.QueueRollback(r.Context(), ns, name, revision, r.PostForm.Get("configuration"), actor)
			if op != nil {
				operationID = op.ID
			}
		case "track":
			trackApp, trackErr := d.rec.Apps.GetApplication(r.Context(), ns, name)
			if trackErr != nil || trackApp == nil {
				http.NotFound(w, r)
				return
			}
			trackApp.ApplyDefaults()
			if trackApp.Project != project || d.rec.Projects.ValidateApplication(*trackApp) != nil || !d.rec.Projects.Allows(trackApp.Project, permission, actor.Groups) {
				err = reconciler.ErrOperationDenied
				break
			}
			report, planErr := d.rec.PlanConfigured(r.Context(), *trackApp)
			if planErr != nil {
				err = planErr
				break
			}
			var op *store.SyncOperation
			op, err = d.rec.QueueTrack(r.Context(), ns, name, report.Revision, reconciler.ConfigurationDigest(*trackApp), actor)
			if op != nil {
				operationID = op.ID
			}
		case "pause", "resume", "cancel":
			err = d.rec.ControlRollout(r.Context(), ns, name, action, actor.Name, actor.Groups...)
		case "retain", "delete":
			err = d.rec.ResolveOrphan(r.Context(), ns, name, action == "delete", actor.Groups...)
		default:
			panic("action validated above")
		}
		if err != nil {
			_ = d.recordAudit(auth, r, action, project, ns+"/"+name, revision, operationID, "failed")
			code := http.StatusConflict
			if errors.Is(err, reconciler.ErrApplicationMissing) || errors.Is(err, reconciler.ErrOperationDenied) {
				code = http.StatusNotFound
			}
			http.Error(w, err.Error(), code)
			return
		}
		if err := d.recordAudit(auth, r, action, project, ns+"/"+name, revision, operationID, "accepted"); err != nil {
			http.Error(w, "Audit history is unavailable", http.StatusServiceUnavailable)
			return
		}
		switch action {
		case "sync", "rollback", "track", "pause", "resume", "cancel":
			d.enqueue(operator.Key{Kind: reconciler.KindApplication, Namespace: ns, Name: name})
		}
		location := "/application?" + url.Values{"namespace": {ns}, "name": {name}}.Encode()
		if action == "delete" {
			location = "/applications"
		}
		http.Redirect(w, r, location, http.StatusSeeOther)
	})))
}

func validCSRF(auth *webui.OIDC, r *http.Request) bool {
	token := auth.CSRFToken(r)
	return token != "" && subtle.ConstantTimeCompare([]byte(token), []byte(r.PostForm.Get("csrf_token"))) == 1
}

var deploymentPreview = template.Must(template.New("preview").Parse(`<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Review deployment · Tug</title><link rel="stylesheet" href="/assets/dashboard.css">
<main class="wrap"><a href="/applications">Applications</a><h1>{{if eq .Action "rollback"}}Review rollback{{else}}Review sync{{end}} for {{.Report.Application.Name}}</h1>
<p>Revision <code>{{.Report.Revision}}</code></p>
{{if .Report.Entries}}<div class="table-panel"><table><thead><tr><th>Wave</th><th>Resource</th><th>Planned change</th></tr></thead><tbody>
{{range .Report.Entries}}<tr><td>{{.Wave}}</td><td>{{.Resource.Key}}</td><td>{{.Details}}
{{if .Blocked}}<p><strong>Blocked by job checks</strong></p>{{end}}
{{if .ValidationMessage}}<p>{{.ValidationMessage}}</p>{{end}}
{{if .Placement}}<ul>{{range .Placement}}<li>{{.Summary}}</li>{{end}}</ul>{{end}}
{{if .PolicyFindings}}<ul>{{range .PolicyFindings}}<li>{{if .Code}}<code>{{.Code}}</code> {{end}}{{.Message}}</li>{{end}}</ul>{{end}}
</td></tr>{{end}}
</tbody></table></div>{{end}}
{{if .Report.Orphaned}}<h2>Resources removed from Git</h2><ul>{{range .Report.Orphaned}}<li>{{.Key}}</li>{{end}}</ul>{{end}}
{{if .Report.Bundle.Hooks}}<h2>Deploy hooks</h2>{{if .Report.CheckHooks}}<p>Tug runs job checks for each hook when it is ready to register.</p>{{end}}<ul>{{range .Report.Bundle.Hooks}}<li>{{.Phase}} · {{.Job.ID}}</li>{{end}}</ul>{{end}}
{{if .CanDeploy}}<form method="post" action="/application/operation" class="operation">
<input type="hidden" name="csrf_token" value="{{.CSRF}}">
<input type="hidden" name="namespace" value="{{.Report.Application.Namespace}}">
<input type="hidden" name="name" value="{{.Report.Application.Name}}">
<input type="hidden" name="revision" value="{{.Report.Revision}}">
<input type="hidden" name="configuration" value="{{.Configuration}}">
<button name="action" value="{{.Action}}" type="submit">{{if eq .Action "rollback"}}Roll back to this revision{{else}}Sync this revision{{end}}</button></form>{{end}}
</main></html>`))
