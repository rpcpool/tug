package reconciler_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/jobpins"
	"github.com/rpcpool/triton/internal/reconciler"
	"github.com/rpcpool/triton/internal/spec"
	"github.com/rpcpool/triton/internal/store"
)

const releasePrefix = "https://example.com/tool/releases/"

func artifactPins(t *testing.T, version string) jobpins.Pins {
	t.Helper()
	pins, err := jobpins.Parse(fmt.Sprintf(`[{"release_prefix":%q,"version":%q,"sha256":{"tool-amd64":%q}}]`,
		releasePrefix, version, strings.Repeat("a", 64)))
	if err != nil {
		t.Fatal(err)
	}
	return pins
}

type artifactPlanJobs struct {
	*fakeJobsAPI
	planned *api.Job
}

func (j *artifactPlanJobs) Plan(job *api.Job, diff bool, opts *api.WriteOptions) (*api.JobPlanResponse, *api.WriteMeta, error) {
	j.planned = cloneJobTest(job)
	return j.fakeJobsAPI.Plan(job, diff, opts)
}

func TestArtifactPinsBeforePlanningValidationAndRegistration(t *testing.T) {
	dir := t.TempDir()
	writeManifest(t, dir, "app.nomad.json", fmt.Sprintf(`{
 "ID": "app",
 "TaskGroups": [{"Name": "main", "Tasks": [{"Name": "setup", "Artifacts": [
  {"GetterSource":%q,"GetterOptions":{"checksum":"sha256:old"}}
 ]}]}]
}`, releasePrefix+"v1/tool-amd64"))
	app := spec.Application{Name: "app", Source: spec.Source{RepoURL: "git"}, SyncPolicy: spec.SyncPolicy{Automated: true}}
	sim := newFakeNomad()
	backend := sim.backend()
	jobs := &artifactPlanJobs{fakeJobsAPI: &fakeJobsAPI{sim}}
	backend.Jobs = jobs
	rec := reconciler.NewApplicationReconciler(reconciler.NewStaticAppProvider(app), staticCheckout{dir, testRevision}, backend, store.NewMemoryStore(), nil)
	ctx := t.Context()
	unpinned, err := rec.Plan(ctx, app)
	if err != nil {
		t.Fatal(err)
	}

	assertPinned := func(job *api.Job, expectedVersion string) {
		t.Helper()
		artifact := job.TaskGroups[0].Tasks[0].Artifacts[0]
		if artifact.GetterSource == nil || *artifact.GetterSource != releasePrefix+expectedVersion+"/tool-amd64" ||
			artifact.GetterOptions["checksum"] != "sha256:"+strings.Repeat("a", 64) {
			t.Fatalf("incorrect artifact pin: %+v", artifact)
		}
	}
	rec.ArtifactPins = artifactPins(t, "v2")
	rec.JobPolicy = evaluatingJobPolicy(func(_ context.Context, input reconciler.JobPolicyInput) ([]reconciler.JobFinding, error) {
		assertPinned(input.Job, "v2")
		return nil, nil
	})
	plan, err := rec.Plan(ctx, app)
	if err != nil {
		t.Fatal(err)
	}
	assertPinned(jobs.planned, "v2")
	if plan.Bundle.Digest == unpinned.Bundle.Digest || plan.Entries[0].Resource.Hash == unpinned.Entries[0].Resource.Hash {
		t.Fatal("pin change did not change desired content hashes")
	}
	if _, err := rec.Reconcile(ctx, applicationRequest(app)); err != nil {
		t.Fatal(err)
	}
	assertPinned(sim.jobs["default/app"], "v2")

	rec.ArtifactPins = artifactPins(t, "v3")
	rec.JobPolicy = nil
	plan, err = rec.Plan(ctx, app)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Revision != testRevision || plan.SyncStatus != store.SyncStatusOutOfSync {
		t.Fatalf("new pin at same revision did not cause drift: %s %s", plan.Revision, plan.SyncStatus)
	}
	if _, err := rec.Reconcile(ctx, applicationRequest(app)); err != nil {
		t.Fatal(err)
	}
	assertPinned(sim.jobs["default/app"], "v3")
}

func TestArtifactPinsInvalidateManualSync(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	writeManifest(t, dir, "app.var.hcl", `variable "app" { items = { value = "demo" } }`)
	app := spec.Application{Name: "app", Source: spec.Source{RepoURL: "git"}}
	sim := newFakeNomad()
	rec := reconciler.NewApplicationReconciler(reconciler.NewStaticAppProvider(app), staticCheckout{dir, testRevision}, sim.backend(), store.NewMemoryStore(), nil)
	actor := reconciler.OperationActor{Subject: "operator", Name: "operator"}

	unpinned := rec.ConfigurationDigest(app)
	rec.ArtifactPins = artifactPins(t, "v2")
	if _, err := rec.QueueSync(ctx, "default", app.Name, testRevision, unpinned, actor); !errors.Is(err, reconciler.ErrSyncConflict) {
		t.Fatalf("queued sync from a stale preview: %v", err)
	}
	if _, err := rec.QueueSync(ctx, "default", app.Name, testRevision, rec.ConfigurationDigest(app), actor); err != nil {
		t.Fatal(err)
	}
	rec.ArtifactPins = artifactPins(t, "v3")
	if _, err := rec.Reconcile(ctx, applicationRequest(app)); err == nil || sim.variables["default/app"] != nil {
		t.Fatalf("ran sync with pins that differ from the queued operation: %v", err)
	}
}

func TestArtifactPinChangeStartsNewRegionalRollout(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	writeManifest(t, dir, "app.var.hcl", `variable "app" { items = { value = "demo" } }`)
	apps, err := spec.ParseApplicationBytes([]byte(`
regional_deployment "demo" {
 template {
  source { repo_url = "git" }
  sync_policy { automated = true }
 }
 target "east" { namespace = "canary" }
 target "west" { namespace = "production" }
 rollout {
  group "canary" { regions = ["east"] }
  group "rest" { regions = ["west"] }
 }
}`), "demo.regional.hcl")
	if err != nil {
		t.Fatal(err)
	}
	sim := newFakeNomad()
	rec := reconciler.NewApplicationReconciler(reconciler.NewStaticAppProvider(apps...), staticCheckout{dir, testRevision}, sim.backend(), store.NewMemoryStore(), nil)
	rec.ArtifactPins = artifactPins(t, "v1")
	canary := applicationRequest(apps[0])
	production := applicationRequest(apps[1])
	if _, err := rec.Reconcile(ctx, canary); err != nil {
		t.Fatal(err)
	}
	rec.ArtifactPins = artifactPins(t, "v2")
	if result, err := rec.Reconcile(ctx, production); err != nil || result.RequeueAfter == 0 || sim.variables["production/app"] != nil {
		t.Fatalf("production bypassed canary at the same Git revision: %+v %v", result, err)
	}
	if _, err := rec.Reconcile(ctx, canary); err != nil {
		t.Fatal(err)
	}
	if _, err := rec.Reconcile(ctx, production); err != nil {
		t.Fatal(err)
	}
	if sim.variables["production/app"] == nil {
		t.Fatal("healthy canary did not release production")
	}
}
