package reconciler_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/reconciler"
	"github.com/rpcpool/triton/internal/spec"
	"github.com/rpcpool/triton/internal/store"
)

type planningJobs struct {
	*hookJobs
	failures map[string]*api.AllocationMetric
	planErr  error
}

func (j *planningJobs) Plan(job *api.Job, diff bool, q *api.WriteOptions) (*api.JobPlanResponse, *api.WriteMeta, error) {
	if j.planErr != nil {
		return nil, nil, j.planErr
	}
	plan, meta, err := j.hookJobs.Plan(job, diff, q)
	plan.FailedTGAllocs = j.failures
	return plan, meta, err
}

type evaluatingJobPolicy func(context.Context, reconciler.JobPolicyInput) ([]reconciler.JobFinding, error)

func (f evaluatingJobPolicy) EvaluateJob(ctx context.Context, input reconciler.JobPolicyInput) ([]reconciler.JobFinding, error) {
	return f(ctx, input)
}

func jobValidationFixture(t *testing.T, strict, automated bool) (*reconciler.ApplicationReconciler, *planningJobs, spec.Application, string) {
	t.Helper()
	dir := t.TempDir()
	writeManifest(t, dir, "web.nomad.hcl", `job "web" { datacenters = ["test"] }`)
	projectDir := t.TempDir()
	writeManifest(t, projectDir, "projects.hcl", fmt.Sprintf(`
project "test" {
  require_placement = %t
  sources = ["fixture"]
  kinds = ["Job"]
  sync_groups = ["operators"]
  destination {
    region = "test"
    namespace = "default"
  }
}
`, strict))
	projects, err := spec.LoadProjects(filepath.Join(projectDir, "projects.hcl"))
	if err != nil {
		t.Fatal(err)
	}
	app := spec.Application{
		Name: "web", Project: "test", Source: spec.Source{RepoURL: "fixture"},
		Destination: spec.Destination{Region: "test", Namespace: "default"},
		SyncPolicy:  spec.SyncPolicy{Automated: automated},
	}
	app.ApplyDefaults()
	sim := newFakeNomad()
	jobs := &planningJobs{hookJobs: &hookJobs{fakeJobsAPI: &fakeJobsAPI{sim}}}
	backend := sim.backend()
	backend.Jobs = jobs
	rec := reconciler.NewApplicationReconciler(reconciler.NewStaticAppProvider(app), staticCheckout{dir, testRevision}, backend, store.NewMemoryStore(), nil)
	rec.Projects = projects
	return rec, jobs, app, dir
}

func exhaustedPlacement() map[string]*api.AllocationMetric {
	return map[string]*api.AllocationMetric{
		"web": {
			NodePool: "workers", NodesInPool: 3, NodesEvaluated: 3, NodesFiltered: 1,
			ConstraintFiltered: map[string]int{"distinct_hosts": 1}, NodesExhausted: 2,
			DimensionExhausted: map[string]int{"memory": 2}, CoalescedFailures: 2,
		},
	}
}

func TestPlacementPreviewAdvisesAndLeavesUnchangedJobsHealthy(t *testing.T) {
	rec, jobs, app, _ := jobValidationFixture(t, false, true)
	jobs.failures = exhaustedPlacement()
	plan, err := rec.Plan(t.Context(), app)
	if err != nil || plan.HasBlockingJobChecks() {
		t.Fatalf("advisory plan = %v, %v", plan, err)
	}
	finding := plan.Entries[0].Placement[0]
	if finding.TaskGroup != "web" || finding.Unplaced != 3 || finding.NodePool != "workers" ||
		finding.ExhaustedResources["memory"] != 2 || finding.Constraints["distinct_hosts"] != 1 {
		t.Fatalf("missing placement details: %+v", finding)
	}
	if _, err := rec.Reconcile(t.Context(), applicationRequest(app)); err != nil || jobs.jobRegCount != 1 {
		t.Fatalf("advisory placement prevented automated sync: %v", err)
	}

	rec.JobPolicy = evaluatingJobPolicy(func(context.Context, reconciler.JobPolicyInput) ([]reconciler.JobFinding, error) {
		t.Fatal("no-op jobs must skip policy evaluation")
		return nil, nil
	})
	plan, err = rec.Plan(t.Context(), app)
	if err != nil || plan.HasBlockingJobChecks() || len(plan.Entries[0].Placement) != 0 || plan.HealthStatus != store.HealthStatusHealthy {
		t.Fatalf("no-op plan reported historical placement failures: %v, %v", plan, err)
	}
}

func TestJobChecksUseFreshPlanAfterManualPreview(t *testing.T) {
	for _, scenario := range []struct {
		name       string
		placement  bool
		wantReason string
	}{
		{"capacity changed", true, "requires a feasible Nomad placement"},
		{"policy changed", false, "Job policy denied registration"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			rec, jobs, app, _ := jobValidationFixture(t, scenario.placement, false)
			denied := false
			if !scenario.placement {
				rec.JobPolicy = evaluatingJobPolicy(func(_ context.Context, input reconciler.JobPolicyInput) ([]reconciler.JobFinding, error) {
					if input.Project != "test" || input.Region != "test" || input.Namespace != "default" ||
						input.Job == nil || *input.Job.ID != "web" {
						t.Fatalf("wrong policy context: %+v", input)
					}
					if denied {
						return []reconciler.JobFinding{{Code: "test_rule", Message: "private policy reason"}}, nil
					}
					return nil, nil
				})
			}
			plan, err := rec.Plan(t.Context(), app)
			if err != nil || plan.HasBlockingJobChecks() {
				t.Fatalf("clean preview rejected: %v, %v", plan, err)
			}
			actor := reconciler.OperationActor{Subject: "user", Name: "user", Groups: []string{"operators"}}
			if _, err := rec.QueueSync(t.Context(), app.Namespace, app.Name, testRevision, reconciler.ConfigurationDigest(app), actor); err != nil {
				t.Fatal(err)
			}
			denied = true
			if scenario.placement {
				jobs.failures = exhaustedPlacement()
			}
			_, err = rec.Reconcile(t.Context(), applicationRequest(app))
			if err == nil || !strings.Contains(err.Error(), scenario.wantReason) || strings.Contains(err.Error(), "private policy reason") || jobs.jobRegCount != 0 {
				t.Fatalf("fresh registration checks = %v; registrations=%d", err, jobs.jobRegCount)
			}
			status, err := rec.Store.GetStatus(t.Context(), app.Namespace, app.Name)
			if err != nil || status == nil || status.PendingSync != nil || len(status.SyncHistory) != 1 || status.SyncHistory[0].Phase != "Failed" {
				t.Fatalf("blocked sync did not record failure: %v, %v", status, err)
			}
			blocked, err := rec.Plan(t.Context(), app)
			if err != nil || !blocked.HasBlockingJobChecks() {
				t.Fatalf("new preview did not show the blocked check: %v, %v", blocked, err)
			}
		})
	}
}

func TestRequiredPlacementBlocksPreviewWhenNomadPlanUnavailable(t *testing.T) {
	rec, jobs, app, _ := jobValidationFixture(t, true, true)
	jobs.planErr = errors.New("private scheduler error")
	report, err := rec.Plan(t.Context(), app)
	if err != nil || !report.HasBlockingJobChecks() || report.Entries[0].ValidationMessage != "Nomad job plan unavailable" {
		t.Fatalf("missing blocked preview: %v, %v", report, err)
	}
	_, err = rec.Reconcile(t.Context(), applicationRequest(app))
	if err == nil || !strings.Contains(err.Error(), "Nomad job plan unavailable") || strings.Contains(err.Error(), "private scheduler error") || jobs.jobRegCount != 0 {
		t.Fatalf("failed plan reached registration or exposed the backend error: %v; registrations=%d", err, jobs.jobRegCount)
	}
}

func TestPolicyUnavailableStopsAutomaticHookRegistration(t *testing.T) {
	rec, jobs, app, dir := jobValidationFixture(t, false, true)
	writeManifest(t, dir, "pre-sync-check.nomad.hcl", `job "check" {
  type = "batch"
  group "main" {}
}`)
	rec.JobPolicy = evaluatingJobPolicy(func(_ context.Context, input reconciler.JobPolicyInput) ([]reconciler.JobFinding, error) {
		if input.Job == nil || !strings.HasPrefix(*input.Job.ID, "tug-hook-") {
			t.Fatalf("hook policy did not receive the submitted job: %+v", input)
		}
		return nil, errors.New("private upstream error")
	})
	_, err := rec.Reconcile(t.Context(), applicationRequest(app))
	if err == nil || !strings.Contains(err.Error(), "Job policy check unavailable") || strings.Contains(err.Error(), "private upstream error") || jobs.jobRegCount != 0 {
		t.Fatalf("hook registered while its policy was unavailable: %v; registrations=%d", err, jobs.jobRegCount)
	}
}
