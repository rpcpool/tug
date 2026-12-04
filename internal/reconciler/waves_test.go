package reconciler_test

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/git"
	"github.com/rpcpool/triton/internal/operator"
	"github.com/rpcpool/triton/internal/reconciler"
	"github.com/rpcpool/triton/internal/spec"
	"github.com/rpcpool/triton/internal/store"
)

type waveJobs struct {
	*fakeJobsAPI
	deploymentStatus  string
	deploymentVersion uint64
	jobVersion        uint64
}

func (j *waveJobs) Info(id string, q *api.QueryOptions) (*api.Job, *api.QueryMeta, error) {
	job, meta, err := j.fakeJobsAPI.Info(id, q)
	if job != nil {
		job.Version = &j.jobVersion
	}
	return job, meta, err
}

func (j *waveJobs) LatestDeployment(_ string, _ *api.QueryOptions) (*api.Deployment, *api.QueryMeta, error) {
	return &api.Deployment{Status: j.deploymentStatus, JobVersion: j.deploymentVersion}, nil, nil
}

func (j *waveJobs) Allocations(_ string, _ bool, _ *api.QueryOptions) ([]*api.AllocationListStub, *api.QueryMeta, error) {
	return nil, nil, nil
}

func TestSyncWavesWaitForDeploymentBeforeApplyingAndPruning(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	for name, body := range map[string]string{
		"wave--2-prepare.nomad.hcl": `job "prepare" {
  datacenters = ["dc1"]
  group "prepare" {
    count = 1
  }
}`,
		"wave--2-dependencies.var.hcl": `variable "dependencies" { items = { READY = "yes" } }`,
		"wave-2-late.var.hcl":          `variable "late" { items = { READY = "yes" } }`,
		"wave-10-web.nomad.hcl":        `job "web" { datacenters = ["dc1"] }`,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	app := spec.Application{
		Name: "waves", Source: spec.Source{RepoURL: dir},
		SyncPolicy: spec.SyncPolicy{Automated: true, Prune: true},
	}
	fetcher, err := git.NewRepositoryFetcher(t.TempDir(), git.SSHConfig{})
	if err != nil {
		t.Fatal(err)
	}
	sim := newFakeNomad()
	backend := sim.backend()
	jobs := &waveJobs{fakeJobsAPI: &fakeJobsAPI{sim}, deploymentStatus: api.DeploymentStatusRunning}
	backend.Jobs = jobs

	old := &api.Job{ID: new("old"), Meta: map[string]string{
		reconciler.MetaManagedBy: reconciler.MetaManagedByValue, reconciler.MetaApp: "waves", reconciler.MetaAppNamespace: "default",
	}}
	if _, _, err := jobs.Register(old, nil); err != nil {
		t.Fatal(err)
	}
	statusStore := store.NewMemoryStore()
	if err := statusStore.PutStatus(ctx, store.ApplicationStatus{
		Application: "waves", Namespace: "default", LastSyncedRevision: "old",
		ManagedResources: []store.ResourceRef{{Kind: store.ResourceKindJob, Namespace: "default", Name: "old"}},
	}); err != nil {
		t.Fatal(err)
	}
	rec := reconciler.NewApplicationReconciler(reconciler.NewStaticAppProvider(app), fetcher, backend, statusStore, nil)
	plan, err := rec.Plan(ctx, app)
	if err != nil {
		t.Fatal(err)
	}
	var gotOrder []string
	var gotWaves []int
	for _, entry := range plan.Entries {
		gotOrder = append(gotOrder, entry.Resource.Name)
		gotWaves = append(gotWaves, entry.Wave)
	}
	if !reflect.DeepEqual(gotOrder, []string{"dependencies", "prepare", "late", "web"}) ||
		!reflect.DeepEqual(gotWaves, []int{-2, -2, 2, 10}) {
		t.Fatalf("plan order = %v, waves = %v", gotOrder, gotWaves)
	}
	if len(sim.jobs) != 1 || len(sim.variables) != 0 {
		t.Fatal("plan mutated Nomad")
	}

	req := operator.Request{Key: operator.Key{Kind: "Application", Namespace: "default", Name: "waves"}}
	for i := 0; i < 3; i++ {
		if i == 2 {
			jobs.deploymentStatus = api.DeploymentStatusSuccessful
			jobs.jobVersion = 1
		}
		result, err := rec.Reconcile(ctx, req)
		if err != nil || result.RequeueAfter <= 0 {
			t.Fatalf("pending reconcile = (%+v, %v)", result, err)
		}
		if sim.jobs["default/prepare"] == nil || sim.variables["default/dependencies"] == nil {
			t.Fatal("first wave was not applied")
		}
		if sim.jobs["default/web"] != nil || sim.variables["default/late"] != nil || sim.jobs["default/old"] == nil {
			t.Fatal("pending wave advanced or pruned")
		}
		st, err := statusStore.GetStatus(ctx, "default", "waves")
		if err != nil || st == nil || st.HealthStatus != store.HealthStatusProgressing ||
			st.LastSyncedRevision != "old" || len(st.ManagedResources) != 3 {
			t.Fatalf("pending sync status = (%+v, %v)", st, err)
		}
	}

	jobs.deploymentStatus = api.DeploymentStatusSuccessful
	jobs.deploymentVersion = jobs.jobVersion
	result, err := rec.Reconcile(ctx, req)
	if err != nil || result.RequeueAfter != 0 {
		t.Fatalf("completed reconcile = (%+v, %v)", result, err)
	}
	if sim.jobs["default/web"] == nil || sim.variables["default/late"] == nil || sim.jobs["default/old"] != nil {
		t.Fatal("completed rollout did not apply later waves and prune")
	}
	st, err := statusStore.GetStatus(ctx, "default", "waves")
	if err != nil || st == nil || st.LastSyncedRevision == "old" ||
		st.SyncStatus != store.SyncStatusSynced || len(st.ManagedResources) != 4 {
		t.Fatalf("completed sync status = (%+v, %v)", st, err)
	}
}

func TestExplicitWavesUseResourceIdentity(t *testing.T) {
	dir := t.TempDir()
	writeManifest(t, dir, "wave--9-api.nomad.hcl", `job "api" { datacenters = ["dc"] }`)
	writeManifest(t, dir, "wave-7-cache.var.hcl", `variable "app/cache" { items = { value = "warm" } }`)
	writeManifest(t, dir, "wave--4-legacy.var.hcl", `variable "legacy" { items = { value = "warm" } }`)
	writeManifest(t, dir, "waves.hcl", `waves = {
 "Job/default/api" = 10
 "Variable/default/app/cache" = 0
}`)
	app := spec.Application{Name: "waves", Source: spec.Source{RepoURL: "fixture"}}
	rec := reconciler.NewApplicationReconciler(reconciler.NewStaticAppProvider(app), staticCheckout{dir, testRevision}, newFakeNomad().backend(), store.NewMemoryStore(), nil)
	for _, name := range []string{"wave--9-api.nomad.hcl", "renamed.nomad.hcl"} {
		report, err := rec.Plan(t.Context(), app)
		if err != nil {
			t.Fatal(err)
		}
		got := make([]int, 0, len(report.Entries))
		for _, entry := range report.Entries {
			got = append(got, entry.Wave)
		}
		if !reflect.DeepEqual(got, []int{-4, 0, 10}) || report.Entries[2].Resource.Name != "api" {
			t.Fatalf("%s: wrong order: %+v", name, report.Entries)
		}
		if name == "wave--9-api.nomad.hcl" {
			if err := os.Rename(filepath.Join(dir, name), filepath.Join(dir, "renamed.nomad.hcl")); err != nil {
				t.Fatal(err)
			}
		}
	}
}
