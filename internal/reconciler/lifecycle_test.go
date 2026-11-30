package reconciler_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/git"
	"github.com/rpcpool/triton/internal/operator"
	"github.com/rpcpool/triton/internal/reconciler"
	"github.com/rpcpool/triton/internal/spec"
	"github.com/rpcpool/triton/internal/store"
)

const testRevision = "1111111111111111111111111111111111111111"

type staticCheckout struct{ dir, tip string }

func (s staticCheckout) Fetch(_ context.Context, source spec.Source) (*git.CheckoutResult, error) {
	rev := s.tip
	if len(source.TargetRevision) == 40 {
		rev = source.TargetRevision
	}
	return &git.CheckoutResult{ManifestDir: s.dir, Revision: rev}, nil
}

func TestAutomaticVersionHistoryAndDurableRollback(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	writeManifest(t, dir, "web.nomad.hcl", `job "web" { datacenters = ["dc"] }`)
	firstRevision, secondRevision := testRevision, strings.Repeat("2", 40)
	app := spec.Application{Name: "web", Source: spec.Source{RepoURL: "git"}, SyncPolicy: spec.SyncPolicy{Automated: true}}
	apps := reconciler.NewStaticAppProvider(app)
	statuses := store.NewMemoryStore()
	audit := store.NewMemoryAuditStore()
	nomad := newFakeNomad()
	rec := reconciler.NewApplicationReconciler(apps, staticCheckout{dir, firstRevision}, nomad.backend(), statuses, nil)
	rec.Audit = audit
	reconcileToCompletion := func() {
		t.Helper()
		for attempt := 0; attempt < 4; attempt++ {
			result, err := rec.Reconcile(ctx, applicationRequest(app))
			if err != nil {
				t.Fatal(err)
			}
			if result.RequeueAfter == 0 {
				return
			}
		}
		t.Fatal("rollout did not finish")
	}
	reconcileToCompletion()
	status, err := statuses.GetStatus(ctx, "default", app.Name)
	if err != nil || status == nil || len(status.VersionHistory) != 1 || status.VersionHistory[0].Revision != firstRevision ||
		status.VersionHistory[0].Actor != "automation" || status.VersionHistory[0].Action != "deploy" {
		t.Fatalf("automatic deployment was not recorded: %+v %v", status, err)
	}
	rec.Fetcher = staticCheckout{dir, secondRevision}
	reconcileToCompletion()
	status, err = statuses.GetStatus(ctx, "default", app.Name)
	if err != nil || status == nil || len(status.VersionHistory) != 2 || status.VersionHistory[0].Revision != secondRevision {
		t.Fatalf("new automatic revision was not added to history: %+v %v", status, err)
	}
	if _, err := rec.QueueRollback(ctx, "default", app.Name, firstRevision, reconciler.ConfigurationDigest(app), reconciler.OperationActor{Subject: "operator", Name: "operator"}); err != nil {
		t.Fatal(err)
	}
	reconcileToCompletion()
	status, err = statuses.GetStatus(ctx, "default", app.Name)
	if err != nil || status == nil || status.LastSyncedRevision != firstRevision || status.RevisionOverride == nil ||
		status.RevisionOverride.Revision != firstRevision || status.VersionHistory[0].Action != "rollback" {
		t.Fatalf("rollback was not pinned and recorded: %+v %v", status, err)
	}
	reconcileToCompletion()
	status, err = statuses.GetStatus(ctx, "default", app.Name)
	if err != nil || status == nil || status.LastSyncedRevision != firstRevision {
		t.Fatalf("automatic reconciliation reverted the rollback pin: %+v %v", status, err)
	}
	configured, err := rec.PlanConfigured(ctx, app)
	if err != nil || configured.Revision != secondRevision {
		t.Fatalf("configured source revision was not previewed: %+v %v", configured, err)
	}
	if _, err := rec.QueueTrack(ctx, "default", app.Name, configured.Revision, reconciler.ConfigurationDigest(app), reconciler.OperationActor{Subject: "operator", Name: "operator"}); err != nil {
		t.Fatal(err)
	}
	reconcileToCompletion()
	status, err = statuses.GetStatus(ctx, "default", app.Name)
	if err != nil || status == nil || status.RevisionOverride != nil || status.LastSyncedRevision != secondRevision ||
		status.VersionHistory[0].Action != "track" {
		t.Fatalf("resume to configured revision was not completed: %+v %v", status, err)
	}
	events, err := audit.ListAudit(ctx, time.Time{}, 10, nil)
	if err != nil || len(events) != 4 || events[0].Action != "track" || events[1].Action != "rollback" ||
		events[2].Action != "deploy" || events[3].Action != "deploy" {
		t.Fatalf("deployment audit history is incomplete: %+v %v", events, err)
	}
}

func applicationRequest(app spec.Application) operator.Request {
	return operator.Request{Key: operator.Key{Kind: "Application", Namespace: app.Namespace, Name: app.Name}}
}

func writeManifest(t *testing.T, dir, name, body string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestExplicitAdoptionAndEmptyBundleProtection(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	writeManifest(t, dir, "web.nomad.hcl", `job "web" { datacenters = ["dc"] }`)
	app := spec.Application{Name: "team", Source: spec.Source{RepoURL: "local"}, SyncPolicy: spec.SyncPolicy{Automated: true, Prune: true}}
	sim := newFakeNomad()
	sim.jobs["default/web"] = &api.Job{ID: new("web")}
	st := store.NewMemoryStore()
	apps := reconciler.NewStaticAppProvider(app)
	rec := reconciler.NewApplicationReconciler(apps, staticCheckout{dir, testRevision}, sim.backend(), st, nil)
	if _, err := rec.Reconcile(ctx, applicationRequest(app)); err == nil || sim.jobRegCount != 0 {
		t.Fatalf("unowned job was written: %v", err)
	}
	app.SyncPolicy.Adopt = true
	apps.Set(app)
	if _, err := rec.Reconcile(ctx, applicationRequest(app)); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "web.nomad.hcl")); err != nil {
		t.Fatal(err)
	}
	if _, err := rec.Reconcile(ctx, applicationRequest(app)); err == nil || sim.jobs["default/web"] == nil {
		t.Fatalf("empty bundle pruned job: %v", err)
	}
	app.SyncPolicy.AllowEmpty = true
	apps.Set(app)
	if _, err := rec.Reconcile(ctx, applicationRequest(app)); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(strings.Join(sim.deregJobs, ","), "default/web") {
		t.Fatal("explicit empty prune did not clean up the owned job")
	}
}

func TestManualSyncPinsRevisionAndRecordsHistory(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	writeManifest(t, dir, "web.nomad.hcl", `job "web" { datacenters = ["dc"] }`)
	app := spec.Application{Name: "manual", Source: spec.Source{RepoURL: "git", Variables: map[string]string{"image": "private-value"}}}
	sim := newFakeNomad()
	st := store.NewMemoryStore()
	rec := reconciler.NewApplicationReconciler(reconciler.NewStaticAppProvider(app), staticCheckout{dir, strings.Repeat("2", 40)}, sim.backend(), st, nil)
	if _, err := rec.QueueSync(ctx, "default", app.Name, testRevision, reconciler.ConfigurationDigest(app), reconciler.OperationActor{Subject: "operator@example.test", Name: "operator@example.test"}); err != nil {
		t.Fatal(err)
	}
	if result, err := rec.Reconcile(ctx, applicationRequest(app)); err != nil || result.RequeueAfter == 0 {
		t.Fatalf("expected health wait: %+v %v", result, err)
	}
	if _, err := rec.Reconcile(ctx, applicationRequest(app)); err != nil {
		t.Fatal(err)
	}
	status, err := st.GetStatus(ctx, "default", app.Name)
	if err != nil || status.PendingSync != nil || len(status.SyncHistory) != 1 {
		t.Fatalf("operation was not recorded: %+v %v", status, err)
	}
	op := status.SyncHistory[0]
	if op.Phase != "Succeeded" || op.Actor != "operator@example.test" || op.Revision != testRevision || len(op.Variables) != 1 || op.Variables[0] != "image" || len(op.Waves) != 1 {
		t.Fatalf("unexpected history: %+v", op)
	}
}

func TestProgressiveRolloutAndOrphanDeletion(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	writeManifest(t, dir, "app.var.hcl", `variable "app" { items = { value = "demo" } }`)
	apps, err := spec.ParseApplicationBytes([]byte(`
regional_deployment "demo" {
 template {
  source { repo_url = "git" }
  sync_policy { automated = true }
 }
 target "east" { namespace = "east" }
 target "west" { namespace = "west" }
 rollout {
  group "canary" { regions = ["east"] }
  group "rest" { regions = ["west"] }
 }
}`), "demo.regional.hcl")
	if err != nil {
		t.Fatal(err)
	}
	sim := newFakeNomad()
	st := store.NewMemoryStore()
	if err := st.PutStatus(ctx, store.ApplicationStatus{
		Application: "generated-east", Namespace: "default", ApplicationSet: "demo", DestinationRegion: "east",
		RolloutRevision: testRevision, RolloutFingerprint: apps[0].Rollout.Fingerprint, RolloutStarted: true,
		LastSyncedRevision: testRevision, SyncStatus: store.SyncStatusSynced, HealthStatus: store.HealthStatusHealthy,
	}); err != nil {
		t.Fatal(err)
	}
	rec := reconciler.NewApplicationReconciler(reconciler.NewStaticAppProvider(apps...), staticCheckout{dir, testRevision}, sim.backend(), st, nil)
	if result, err := rec.Reconcile(ctx, applicationRequest(apps[1])); err != nil || result.RequeueAfter == 0 || sim.variables["west/app"] != nil {
		t.Fatalf("west bypassed the gate: %+v %v", result, err)
	}
	if _, err := rec.Reconcile(ctx, applicationRequest(apps[0])); err != nil {
		t.Fatal(err)
	}
	for _, hold := range []struct{ action, state string }{{"pause", "paused"}, {"cancel", "cancelled"}} {
		if err := rec.ControlRollout(ctx, "default", "demo-east", hold.action, "operator"); err != nil {
			t.Fatal(err)
		}
		if result, err := rec.Reconcile(ctx, applicationRequest(apps[1])); err != nil || result.RequeueAfter == 0 || sim.variables["west/app"] != nil {
			t.Fatalf("west bypassed the held canary: %+v %v", result, err)
		}
		blocked, err := st.GetStatus(ctx, "default", "demo-west")
		if err != nil || blocked == nil || !strings.Contains(blocked.Message, "canary: region east is "+hold.state) {
			t.Fatalf("regional blocker was lost: %+v %v", blocked, err)
		}
	}
	if err := rec.ControlRollout(ctx, "default", "demo-east", "resume", "operator"); err != nil {
		t.Fatal(err)
	}
	if _, err := rec.Reconcile(ctx, applicationRequest(apps[1])); err != nil {
		t.Fatal(err)
	}
	if sim.variables["west/app"] == nil {
		t.Fatal("healthy canary did not release west")
	}
	rec.Apps = reconciler.NewStaticAppProvider(apps[0])
	if err := rec.MarkOrphans(ctx, apps[:1]); err != nil {
		t.Fatal(err)
	}
	status, _ := st.GetStatus(ctx, "default", "demo-west")
	if status == nil || !status.Orphaned || len(status.OrphanedResources) != 1 ||
		status.RegionalDeployment != "demo" || status.ApplicationSet != "" {
		t.Fatalf("orphan status missing: %+v", status)
	}
	generated, err := st.GetStatus(ctx, "default", "generated-east")
	if err != nil || generated == nil || !generated.Orphaned || generated.ApplicationSet != "demo" ||
		generated.RegionalDeployment != "" || !strings.HasPrefix(generated.Message, "ApplicationSet ") {
		t.Fatalf("generated orphan status missing: %+v, %v", generated, err)
	}
	if err := rec.ResolveOrphan(ctx, "default", "generated-east", false); err != nil {
		t.Fatal(err)
	}
	if err := rec.ResolveOrphan(ctx, "default", "demo-west", true); err != nil {
		t.Fatal(err)
	}
	if sim.variables["west/app"] != nil || sim.variables["east/app"] == nil {
		t.Fatal("orphan cleanup affected the wrong inventory")
	}
}

type hookJobs struct {
	*fakeJobsAPI
	state string
}

func (j *hookJobs) Info(id string, q *api.QueryOptions) (*api.Job, *api.QueryMeta, error) {
	job, m, err := j.fakeJobsAPI.Info(id, q)
	if job != nil {
		job.Version = new(uint64(0))
	}
	return job, m, err
}
func (j *hookJobs) LatestDeployment(string, *api.QueryOptions) (*api.Deployment, *api.QueryMeta, error) {
	return nil, nil, nil
}
func (j *hookJobs) Allocations(id string, _ bool, _ *api.QueryOptions) ([]*api.AllocationListStub, *api.QueryMeta, error) {
	state := api.AllocClientStatusRunning
	if strings.HasPrefix(id, "tug-hook-") {
		state = j.state
	}
	return []*api.AllocationListStub{{TaskGroup: "main", ClientStatus: state, DesiredStatus: api.AllocDesiredStatusRun}}, nil, nil
}

func TestDeployHooksGateWorkloadAndRecordRuns(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	for _, file := range []string{"pre-sync-migrate.nomad.hcl", "post-sync-check.nomad.hcl"} {
		writeManifest(t, dir, file, `job "hook" {
   type = "batch"
   group "main" {}
  }`)
	}
	writeManifest(t, dir, "workload.var.hcl", `variable "workload" { items = { value = "ready" } }`)
	app := spec.Application{Name: "hooks", Source: spec.Source{RepoURL: "git"}, SyncPolicy: spec.SyncPolicy{Automated: true}}
	sim := newFakeNomad()
	backend := sim.backend()
	jobs := &hookJobs{fakeJobsAPI: &fakeJobsAPI{sim}, state: api.AllocClientStatusRunning}
	backend.Jobs = jobs
	st := store.NewMemoryStore()
	rec := reconciler.NewApplicationReconciler(reconciler.NewStaticAppProvider(app), staticCheckout{dir, testRevision}, backend, st, nil)
	if _, err := rec.Reconcile(ctx, applicationRequest(app)); err != nil || sim.variables["default/workload"] != nil {
		t.Fatalf("workload bypassed pre-hook: %v", err)
	}
	jobs.state = api.AllocClientStatusComplete
	if _, err := rec.Reconcile(ctx, applicationRequest(app)); err != nil || sim.variables["default/workload"] == nil {
		t.Fatalf("completed pre-hook did not admit workload: %v", err)
	}
	jobs.state = api.AllocClientStatusFailed
	if _, err := rec.Reconcile(ctx, applicationRequest(app)); err == nil {
		t.Fatal("failed default post-hook did not block completion")
	}
	status, _ := st.GetStatus(ctx, "default", app.Name)
	if status == nil || len(status.Hooks) != 2 || status.Hooks[1].State != "Failed" || status.LastSyncedRevision == testRevision {
		t.Fatalf("bad hook history: %+v", status)
	}
}

func TestPruneRefusesRecreatedVariable(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	writeManifest(t, dir, "data.var.hcl", `variable "data" { items = { value = "original" } }`)
	app := spec.Application{Name: "prune", Source: spec.Source{RepoURL: "git"}, SyncPolicy: spec.SyncPolicy{Automated: true, Prune: true, AllowEmpty: true}}
	sim := newFakeNomad()
	st := store.NewMemoryStore()
	rec := reconciler.NewApplicationReconciler(reconciler.NewStaticAppProvider(app), staticCheckout{dir, testRevision}, sim.backend(), st, nil)
	if _, err := rec.Reconcile(ctx, applicationRequest(app)); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "data.var.hcl")); err != nil {
		t.Fatal(err)
	}
	replacement := &api.Variable{Path: "data", CreateIndex: 99, ModifyIndex: 99, Items: map[string]string{"value": "different owner"}}
	sim.variables["default/data"] = replacement
	if _, err := rec.Reconcile(ctx, applicationRequest(app)); err == nil {
		t.Fatal("expected ownership conflict")
	}
	status, err := st.GetStatus(ctx, "default", app.Name)
	if err != nil || sim.variables["default/data"] != replacement || len(status.ManagedResources) != 1 || len(status.OrphanedResources) != 1 {
		t.Fatalf("unsafe prune or lost inventory: %+v %v", status, err)
	}
}

func TestProjectRejectsManifestDestinationBeforeWrites(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	writeManifest(t, dir, "app.var.hcl", `variable "app" {
   namespace = "other-team"
   items = { value = "demo" }
 }`)
	apps, err := spec.ParseApplicationFile("../../examples/operations/regional.regional.hcl")
	if err != nil {
		t.Fatal(err)
	}
	projects, err := spec.LoadProjects("../../examples/operations/projects.hcl")
	if err != nil {
		t.Fatal(err)
	}
	app := apps[0]
	backend := newFakeNomad()
	rec := reconciler.NewApplicationReconciler(reconciler.NewStaticAppProvider(app), staticCheckout{dir, testRevision}, backend.backend(), store.NewMemoryStore(), nil)
	rec.Projects = projects
	if _, err := rec.QueueSync(ctx, app.Namespace, app.Name, testRevision, reconciler.ConfigurationDigest(app), reconciler.OperationActor{Subject: "viewer", Name: "viewer", Groups: []string{"commerce-observers"}}); err != reconciler.ErrOperationDenied {
		t.Fatalf("viewer can sync: %v", err)
	}
	if _, err := rec.Reconcile(ctx, applicationRequest(app)); err == nil || len(backend.variables) != 0 {
		t.Fatalf("manifest escaped project authorization: %v", err)
	}
}

func TestQueuedOperationsRecheckRolesBeforeDeployment(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	writeManifest(t, dir, "data.var.hcl", `variable "data" { items = { value = "expected" } }`)
	app := spec.Application{
		Name: "example", Project: "test", Source: spec.Source{RepoURL: "git"},
	}
	app.ApplyDefaults()
	loadPolicy := func(group string) spec.ProjectPolicy {
		t.Helper()
		path := filepath.Join(t.TempDir(), "projects.hcl")
		source := fmt.Sprintf(`
project "test" {
  sources = ["git"]
  kinds = ["Variable"]
  destination {
    region = "*"
    namespace = "default"
  }
  role "deployer" { actions = ["sync"] }
  role_binding "deployer" { groups = [%q] }
}
`, group)
		if err := os.WriteFile(path, []byte(source), 0o600); err != nil {
			t.Fatal(err)
		}
		policy, err := spec.LoadProjects(path)
		if err != nil {
			t.Fatal(err)
		}
		return policy
	}
	backend := newFakeNomad()
	st := store.NewMemoryStore()
	audit := store.NewMemoryAuditStore()
	rec := reconciler.NewApplicationReconciler(reconciler.NewStaticAppProvider(app), staticCheckout{dir, testRevision}, backend.backend(), st, nil)
	rec.Projects = loadPolicy("deployer-group")
	rec.Audit = audit
	actor := reconciler.OperationActor{Subject: "verified-subject", Name: "user@example.test", Groups: []string{"deployer-group"}}
	if err := rec.ControlRollout(ctx, app.Namespace, app.Name, "pause", actor.Name, actor.Groups...); !errors.Is(err, reconciler.ErrOperationDenied) {
		t.Fatalf("sync-only group could control rollout: %v", err)
	}
	op, err := rec.QueueSync(ctx, app.Namespace, app.Name, testRevision, reconciler.ConfigurationDigest(app), actor)
	if err != nil {
		t.Fatal(err)
	}
	rec.Projects = loadPolicy("different-group")
	if _, err := rec.Reconcile(ctx, applicationRequest(app)); !errors.Is(err, reconciler.ErrOperationDenied) || len(backend.variables) != 0 {
		t.Fatalf("revoked project role allowed queued operation: %v", err)
	}
	status, err := st.GetStatus(ctx, app.Namespace, app.Name)
	if err != nil || status == nil || status.PendingSync != nil || len(status.SyncHistory) != 1 ||
		status.SyncHistory[0].Phase != "Failed" || status.SyncHistory[0].Authorization != nil {
		t.Fatalf("revoked operation did not finish safely: %+v, %v", status, err)
	}
	events, err := audit.ListAudit(ctx, time.Time{}, 10, nil)
	if err != nil || len(events) != 1 || events[0].Actor != actor.Subject || events[0].ActorName != actor.Name ||
		events[0].OperationID != op.ID || events[0].Project != app.Project || events[0].Action != "sync" {
		t.Fatalf("unexpected audit records: %+v, %v", events, err)
	}
}
