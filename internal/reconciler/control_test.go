package reconciler_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/rpcpool/triton/internal/reconciler"
	"github.com/rpcpool/triton/internal/spec"
	"github.com/rpcpool/triton/internal/store"
)

func TestPausedRegionKeepsItsOrderedSlot(t *testing.T) {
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
  group "production" {
   regions = ["east", "west"]
   max_parallel = 1
  }
 }
}`), "demo.regional.hcl")
	if err != nil {
		t.Fatal(err)
	}
	sim := newFakeNomad()
	statuses := store.NewMemoryStore()
	rec := reconciler.NewApplicationReconciler(reconciler.NewStaticAppProvider(apps...), staticCheckout{dir, testRevision}, sim.backend(), statuses, nil)
	if err := rec.ControlRollout(ctx, "default", apps[0].Name, "pause", "operator"); err != nil {
		t.Fatal(err)
	}
	if result, err := rec.Reconcile(ctx, applicationRequest(apps[1])); err != nil || result.RequeueAfter == 0 || sim.variables["west/app"] != nil {
		t.Fatalf("west bypassed east's reserved slot: %+v %v", result, err)
	}
	status, err := statuses.GetStatus(ctx, "default", apps[1].Name)
	if err != nil || status == nil || !strings.Contains(status.Message, "Reserved for east (paused)") {
		t.Fatalf("slot blocker missing: %+v %v", status, err)
	}
}

func TestAutomaticRolloutControlsPersistAcrossRestart(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	writeManifest(t, dir, "web.nomad.hcl", `job "web" { datacenters = ["dc"] }`)
	app := spec.Application{Name: "demo", Source: spec.Source{RepoURL: "git"}, SyncPolicy: spec.SyncPolicy{Automated: true}}
	apps := reconciler.NewStaticAppProvider(app)
	nomad := newFakeNomad()
	statuses := store.NewMemoryStore()
	rec := reconciler.NewApplicationReconciler(apps, staticCheckout{dir, testRevision}, nomad.backend(), statuses, nil)
	if err := rec.ControlRollout(ctx, "", app.Name, "pause", "operator"); err != nil {
		t.Fatal(err)
	}
	rec = reconciler.NewApplicationReconciler(apps, staticCheckout{dir, testRevision}, nomad.backend(), statuses, nil)
	if _, err := rec.Reconcile(ctx, applicationRequest(app)); err != nil || nomad.jobRegCount != 0 {
		t.Fatalf("paused deployment wrote to Nomad: %v", err)
	}
	if _, err := rec.QueueSync(ctx, "default", app.Name, testRevision, reconciler.ConfigurationDigest(app), reconciler.OperationActor{Subject: "operator", Name: "operator"}); !errors.Is(err, reconciler.ErrRolloutHeld) {
		t.Fatalf("paused application accepted manual sync: %v", err)
	}
	if err := rec.ControlRollout(ctx, "default", app.Name, "resume", "operator"); err != nil {
		t.Fatal(err)
	}
	if _, err := rec.Reconcile(ctx, applicationRequest(app)); err != nil || nomad.jobRegCount != 1 {
		t.Fatalf("resumed deployment did not register: %v", err)
	}
	before, err := statuses.GetStatus(ctx, "default", app.Name)
	if err != nil || before == nil {
		t.Fatalf("missing rollout status: %+v %v", before, err)
	}
	if err := rec.ControlRollout(ctx, "default", app.Name, "cancel", "operator"); err != nil {
		t.Fatal(err)
	}
	writeManifest(t, dir, "web.nomad.hcl", `job "web" { datacenters = ["changed"] }`)
	if _, err := rec.Reconcile(ctx, applicationRequest(app)); err != nil || nomad.jobRegCount != 1 {
		t.Fatalf("cancelled revision wrote to Nomad: %v", err)
	}
	cancelled, err := statuses.GetStatus(ctx, "default", app.Name)
	if err != nil || cancelled == nil || cancelled.RolloutControl == nil || cancelled.RolloutControl.State != store.RolloutCancelled ||
		cancelled.RolloutControl.Revision != testRevision || cancelled.RolloutControl.Actor != "operator" ||
		cancelled.Message != before.Message || len(cancelled.ManagedResources) != 1 {
		t.Fatalf("cancelled status lost rollout details: %+v %v", cancelled, err)
	}
	rec.Fetcher = staticCheckout{dir, strings.Repeat("2", 40)}
	if _, err := rec.Reconcile(ctx, applicationRequest(app)); err != nil || nomad.jobRegCount != 2 {
		t.Fatalf("new revision did not supersede cancellation: %v", err)
	}
	next, err := statuses.GetStatus(ctx, "default", app.Name)
	if err != nil || next == nil || next.RolloutControl != nil {
		t.Fatalf("superseded cancellation remained active: %+v %v", next, err)
	}
}

func TestPausedManualRolloutRetainsDeadlineAndCancellationHistory(t *testing.T) {
	ctx := context.Background()
	app := spec.Application{Name: "manual", Source: spec.Source{RepoURL: "git"}}
	statuses := store.NewMemoryStore()
	nomad := newFakeNomad()
	rec := reconciler.NewApplicationReconciler(reconciler.NewStaticAppProvider(app), nil, nomad.backend(), statuses, nil)
	op, err := rec.QueueSync(ctx, "default", app.Name, testRevision, reconciler.ConfigurationDigest(app), reconciler.OperationActor{Subject: "deployer", Name: "deployer"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rec.ControlRollout(ctx, "default", app.Name, "pause", "operator"); err != nil {
		t.Fatal(err)
	}
	paused, err := statuses.GetStatus(ctx, "default", app.Name)
	if err != nil || paused == nil || paused.RolloutControl == nil || paused.RolloutControl.State != store.RolloutPaused ||
		paused.PendingSync == nil || paused.PendingSync.Phase != "Paused" {
		t.Fatalf("manual operation was not held: %+v %v", paused, err)
	}
	paused.RolloutControl.UpdatedAt = paused.RolloutControl.UpdatedAt.Add(-time.Hour)
	if err := statuses.PutStatus(ctx, *paused); err != nil {
		t.Fatal(err)
	}
	if err := rec.ControlRollout(ctx, "default", app.Name, "resume", "operator"); err != nil {
		t.Fatal(err)
	}
	resumed, err := statuses.GetStatus(ctx, "default", app.Name)
	if err != nil || resumed == nil || resumed.RolloutControl != nil || resumed.PendingSync == nil || resumed.PendingSync.PausedFor < time.Hour ||
		!resumed.PendingSync.RequestedAt.Equal(op.RequestedAt) {
		t.Fatalf("pause time was not excluded independently of request time: %+v %v", resumed, err)
	}
	if err := rec.ControlRollout(ctx, "default", app.Name, "cancel", "operator"); err != nil {
		t.Fatal(err)
	}
	cancelled, err := statuses.GetStatus(ctx, "default", app.Name)
	if err != nil || cancelled == nil || cancelled.PendingSync != nil || len(cancelled.SyncHistory) != 1 ||
		cancelled.SyncHistory[0].ID != op.ID || cancelled.SyncHistory[0].Phase != "Cancelled" ||
		cancelled.SyncHistory[0].FinishedAt == nil || !strings.Contains(cancelled.SyncHistory[0].Message, "operator") {
		t.Fatalf("cancelled manual operation was not recorded: %+v %v", cancelled, err)
	}
}
