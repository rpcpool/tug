package reconciler_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"

	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/git"
	"github.com/rpcpool/triton/internal/operator"
	"github.com/rpcpool/triton/internal/reconciler"
	"github.com/rpcpool/triton/internal/spec"
	"github.com/rpcpool/triton/internal/store"
)

type fakeNomad struct {
	mu          sync.Mutex
	jobs        map[string]*api.Job
	namespaces  map[string]*api.Namespace
	quotas      map[string]*api.QuotaSpec
	volumes     map[string]*api.CSIVolume
	variables   map[string]*api.Variable
	jobRegCount int
	deregJobs   []string
}

func newFakeNomad() *fakeNomad {
	return &fakeNomad{
		jobs:       make(map[string]*api.Job),
		namespaces: make(map[string]*api.Namespace),
		quotas:     make(map[string]*api.QuotaSpec),
		volumes:    make(map[string]*api.CSIVolume),
		variables:  make(map[string]*api.Variable),
	}
}

func (f *fakeNomad) backend() reconciler.NomadBackend {
	return reconciler.NomadBackend{
		Jobs:       &fakeJobsAPI{f},
		Namespaces: &fakeNamespacesAPI{f},
		Quotas:     &fakeQuotasAPI{f},
		Volumes:    &fakeVolumesAPI{f},
		Variables:  &fakeVariablesAPI{f},
	}
}

type fakeJobsAPI struct{ *fakeNomad }

func (f *fakeJobsAPI) Info(jobID string, q *api.QueryOptions) (*api.Job, *api.QueryMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ns := "default"
	if q != nil && q.Namespace != "" {
		ns = q.Namespace
	}
	job, ok := f.jobs[ns+"/"+jobID]
	if !ok {
		return nil, &api.QueryMeta{}, nil
	}
	return cloneJobTest(job), &api.QueryMeta{}, nil
}

func (f *fakeJobsAPI) Plan(job *api.Job, _ bool, q *api.WriteOptions) (*api.JobPlanResponse, *api.WriteMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ns := "default"
	if q != nil && q.Namespace != "" {
		ns = q.Namespace
	}
	live, ok := f.jobs[ns+"/"+*job.ID]
	diffType := "None"
	if !ok {
		diffType = "Added"
	} else {
		cLive := cloneJobTest(live)
		cLive.Status = nil
		cDes := cloneJobTest(job)
		cDes.Status = nil
		if !reflect.DeepEqual(cLive, cDes) {
			diffType = "Edited"
		}
	}
	return &api.JobPlanResponse{
		Diff: &api.JobDiff{
			Type: diffType,
			ID:   *job.ID,
		},
	}, &api.WriteMeta{}, nil
}

func (f *fakeJobsAPI) Register(job *api.Job, q *api.WriteOptions) (*api.JobRegisterResponse, *api.WriteMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ns := "default"
	if q != nil && q.Namespace != "" {
		ns = q.Namespace
	}
	c := cloneJobTest(job)
	running := "running"
	c.Status = &running
	f.jobs[ns+"/"+*job.ID] = c
	f.jobRegCount++
	return &api.JobRegisterResponse{EvalID: "eval-1"}, &api.WriteMeta{}, nil
}

func (f *fakeJobsAPI) Deregister(jobID string, _ bool, q *api.WriteOptions) (string, *api.WriteMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ns := "default"
	if q != nil && q.Namespace != "" {
		ns = q.Namespace
	}
	delete(f.jobs, ns+"/"+jobID)
	f.deregJobs = append(f.deregJobs, ns+"/"+jobID)
	return "eval-dereg", &api.WriteMeta{}, nil
}

func (f *fakeJobsAPI) ParseHCL(_ string, _ bool) (*api.Job, error) {
	return nil, nil
}

type fakeNamespacesAPI struct{ *fakeNomad }

func (f *fakeNamespacesAPI) Info(name string, _ *api.QueryOptions) (*api.Namespace, *api.QueryMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ns, ok := f.namespaces[name]
	if !ok {
		return nil, &api.QueryMeta{}, nil
	}
	c := *ns
	return &c, &api.QueryMeta{}, nil
}

func (f *fakeNamespacesAPI) Register(ns *api.Namespace, _ *api.WriteOptions) (*api.WriteMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := *ns
	f.namespaces[ns.Name] = &c
	return &api.WriteMeta{}, nil
}

func (f *fakeNamespacesAPI) Delete(name string, _ *api.WriteOptions) (*api.WriteMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.namespaces, name)
	return &api.WriteMeta{}, nil
}

type fakeQuotasAPI struct{ *fakeNomad }

func (f *fakeQuotasAPI) Info(name string, _ *api.QueryOptions) (*api.QuotaSpec, *api.QueryMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	q, ok := f.quotas[name]
	if !ok {
		return nil, &api.QueryMeta{}, nil
	}
	c := *q
	return &c, &api.QueryMeta{}, nil
}

func (f *fakeQuotasAPI) Register(q *api.QuotaSpec, _ *api.WriteOptions) (*api.WriteMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := *q
	f.quotas[q.Name] = &c
	return &api.WriteMeta{}, nil
}

func (f *fakeQuotasAPI) Delete(name string, _ *api.WriteOptions) (*api.WriteMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.quotas, name)
	return &api.WriteMeta{}, nil
}

type fakeVolumesAPI struct{ *fakeNomad }

func (f *fakeVolumesAPI) Info(id string, q *api.QueryOptions) (*api.CSIVolume, *api.QueryMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ns := "default"
	if q != nil && q.Namespace != "" {
		ns = q.Namespace
	}
	v, ok := f.volumes[ns+"/"+id]
	if !ok {
		return nil, &api.QueryMeta{}, nil
	}
	c := *v
	return &c, &api.QueryMeta{}, nil
}

func (f *fakeVolumesAPI) Register(vol *api.CSIVolume, w *api.WriteOptions) (*api.WriteMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ns := "default"
	if w != nil && w.Namespace != "" {
		ns = w.Namespace
	}
	c := *vol
	f.volumes[ns+"/"+vol.ID] = &c
	return &api.WriteMeta{}, nil
}

func (f *fakeVolumesAPI) Deregister(id string, _ bool, w *api.WriteOptions) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	ns := "default"
	if w != nil && w.Namespace != "" {
		ns = w.Namespace
	}
	delete(f.volumes, ns+"/"+id)
	return nil
}

type fakeVariablesAPI struct{ *fakeNomad }

func (f *fakeVariablesAPI) Read(path string, q *api.QueryOptions) (*api.Variable, *api.QueryMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ns := "default"
	if q != nil && q.Namespace != "" {
		ns = q.Namespace
	}
	v, ok := f.variables[ns+"/"+path]
	if !ok {
		return nil, &api.QueryMeta{}, nil
	}
	c := *v
	return &c, &api.QueryMeta{}, nil
}

func (f *fakeVariablesAPI) CheckedUpdate(v *api.Variable, w *api.WriteOptions) (*api.Variable, *api.WriteMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ns := "default"
	if w != nil && w.Namespace != "" {
		ns = w.Namespace
	}
	c := *v
	c.ModifyIndex++
	if old := f.variables[ns+"/"+v.Path]; old != nil {
		c.CreateIndex = old.CreateIndex
	} else {
		c.CreateIndex = c.ModifyIndex
	}
	f.variables[ns+"/"+v.Path] = &c
	return &c, &api.WriteMeta{}, nil
}

func (f *fakeVariablesAPI) Delete(path string, w *api.WriteOptions) (*api.WriteMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ns := "default"
	if w != nil && w.Namespace != "" {
		ns = w.Namespace
	}
	delete(f.variables, ns+"/"+path)
	return &api.WriteMeta{}, nil
}

func cloneJobTest(in *api.Job) *api.Job {
	if in == nil {
		return nil
	}
	b, _ := json.Marshal(in)
	var out api.Job
	_ = json.Unmarshal(b, &out)
	return &out
}

func TestApplicationReconcilerSyncPruneAndSelfHeal(t *testing.T) {
	ctx := context.Background()
	manifestDir := t.TempDir()

	writeFile := func(name, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(manifestDir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	writeFile("01-ns.namespace.hcl", `
namespace "payments" {
  description = "Payments team"
}
`)
	writeFile("02-var.var.hcl", `
variable "nomad/jobs/worker" {
  namespace = "payments"
  items = {
    ENV = "prod"
  }
}
`)
	writeFile("03-web.nomad.hcl", `
job "web" {
  namespace   = "payments"
  datacenters = ["dc1"]
  group "app" {
    count = 1
    task "server" {
      driver = "docker"
      config {
        image = "example/web:v1"
      }
    }
  }
}
`)
	writeFile("04-worker.nomad.hcl", `
job "worker" {
  namespace   = "payments"
  datacenters = ["dc1"]
  group "worker" {
    count = 1
    task "run" {
      driver = "docker"
      config {
        image = "example/worker:v1"
      }
    }
  }
}
`)

	app := spec.Application{
		Name:      "payments-app",
		Namespace: "default",
		Source: spec.Source{
			RepoURL:        manifestDir,
			Path:           ".",
			TargetRevision: "HEAD",
		},
		Destination: spec.Destination{
			Namespace: "payments",
		},
		SyncPolicy: spec.SyncPolicy{
			Automated: true,
			Prune:     true,
			SelfHeal:  true,
		},
	}

	appProvider := reconciler.NewStaticAppProvider(app)
	fetcher, err := git.NewRepositoryFetcher(t.TempDir(), git.SSHConfig{})
	if err != nil {
		t.Fatal(err)
	}
	nomadSim := newFakeNomad()
	stStore := store.NewMemoryStore()

	rec := reconciler.NewApplicationReconciler(appProvider, fetcher, nomadSim.backend(), stStore, nil)

	// 1. First Reconcile: creates namespace, variable, and 2 jobs
	req := operator.Request{
		Key: operator.Key{Kind: "Application", Namespace: "default", Name: "payments-app"},
	}
	if _, err := rec.Reconcile(ctx, req); err != nil {
		t.Fatalf("First Reconcile: %v", err)
	}

	st, err := stStore.GetStatus(ctx, "default", "payments-app")
	if err != nil || st == nil {
		t.Fatalf("GetStatus: err=%v, st=%v", err, st)
	}
	if st.SyncStatus != store.SyncStatusSynced || st.HealthStatus != store.HealthStatusHealthy {
		t.Fatalf("expected Synced/Healthy, got %s/%s (%s)", st.SyncStatus, st.HealthStatus, st.Message)
	}
	if len(st.ManagedResources) != 4 {
		t.Fatalf("expected 4 managed resources, got %d", len(st.ManagedResources))
	}

	// Verify ownership metadata stamped on job
	webJob := nomadSim.jobs["payments/web"]
	if webJob == nil || webJob.Meta[reconciler.MetaManagedBy] != "tug" || webJob.Meta[reconciler.MetaApp] != "payments-app" {
		t.Fatalf("expected tug ownership metadata on web job, got %+v", webJob)
	}
	initialRegs := nomadSim.jobRegCount
	if initialRegs != 2 {
		t.Fatalf("expected 2 job registrations, got %d", initialRegs)
	}

	// 2. Second Reconcile with no drift: Jobs().Plan reports None, so 0 new registrations
	if _, err := rec.Reconcile(ctx, req); err != nil {
		t.Fatalf("Second Reconcile: %v", err)
	}
	if nomadSim.jobRegCount != initialRegs {
		t.Fatalf("expected 0 registrations when in sync, got %d -> %d", initialRegs, nomadSim.jobRegCount)
	}

	// 3. Self-Healing: simulate manual external drift on `payments/web` job in Nomad
	nomadSim.mu.Lock()
	driftedCount := 5
	nomadSim.jobs["payments/web"].TaskGroups[0].Count = &driftedCount
	driftedJobCopy := cloneJobTest(nomadSim.jobs["payments/web"])
	nomadSim.mu.Unlock()

	// Verify NomadEventMapper maps the job event back to `Application/default/payments-app`
	event := api.Event{Topic: api.TopicJob, Payload: map[string]any{"Job": driftedJobCopy}}
	mapper := rec.NomadEventMapper()
	mappedKeys := mapper(event, "payments", "")
	if len(mappedKeys) != 1 || mappedKeys[0].Name != "payments-app" || mappedKeys[0].Namespace != "default" {
		t.Fatalf("expected NomadEventMapper to map drifted job to payments-app, got %+v", mappedKeys)
	}
	if keys := mapper(event, "other", ""); len(keys) != 0 {
		t.Fatalf("event in a different stream namespace queued %+v", keys)
	}

	// Reconcile heals the manual drift back to Git count = 1
	if _, err := rec.Reconcile(ctx, req); err != nil {
		t.Fatalf("Self-heal Reconcile: %v", err)
	}
	if *nomadSim.jobs["payments/web"].TaskGroups[0].Count != 1 {
		t.Fatalf("expected self-heal to restore count=1, got %d", *nomadSim.jobs["payments/web"].TaskGroups[0].Count)
	}

	// 4. Pruning: remove 04-worker.nomad.hcl from Git manifests and reconcile
	if err := os.Remove(filepath.Join(manifestDir, "04-worker.nomad.hcl")); err != nil {
		t.Fatal(err)
	}
	if _, err := rec.Reconcile(ctx, req); err != nil {
		t.Fatalf("Prune Reconcile: %v", err)
	}
	if _, exists := nomadSim.jobs["payments/worker"]; exists {
		t.Fatal("expected orphaned worker job to be deregistered during prune")
	}
	stAfterPrune, _ := stStore.GetStatus(ctx, "default", "payments-app")
	if len(stAfterPrune.ManagedResources) != 3 {
		t.Fatalf("expected 3 managed resources after pruning worker, got %d", len(stAfterPrune.ManagedResources))
	}
}
