package reconciler_test

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/admission"
	"github.com/rpcpool/triton/internal/jobblobs"
	"github.com/rpcpool/triton/internal/reconciler"
	"github.com/rpcpool/triton/internal/spec"
	"github.com/rpcpool/triton/internal/store"
)

type binaryVerificationPlanJobs struct {
	*hookJobs
	planned *api.Job
}

func (j *binaryVerificationPlanJobs) Plan(job *api.Job, diff bool, opts *api.WriteOptions) (*api.JobPlanResponse, *api.WriteMeta, error) {
	j.planned = cloneJobTest(job)
	return j.hookJobs.Plan(job, diff, opts)
}

func TestBinaryVerificationUsesAdmittedJobs(t *testing.T) {
	digest := strings.Repeat("a", 64)
	verifierImage := "registry.example.com/team/cosign@sha256:" + strings.Repeat("b", 64)
	verification, err := jobblobs.Parse(fmt.Sprintf(`{"image":%q,"signers":{"release":{
 "certificate_identity":"signer@example.com","certificate_oidc_issuer":"https://issuer.example.com"
}}}`, verifierImage))
	if err != nil {
		t.Fatal(err)
	}
	mutation, err := admission.Parse(`{"mutations":[{
 "match":{"job":"app","group":"main"},
 "patch":[{"op":"replace","path":"/Tasks/0/Config/command","value":"local/app"}]
}]}`)
	if err != nil {
		t.Fatal(err)
	}
	annotation := fmt.Sprintf(`[{"group":"main","task":"app","binary_path":"local/app","bundle_path":"local/app.bundle","sha256":%q,"signer":"release"}]`, digest)
	job := fmt.Sprintf(`{
 "ID":"app",
 "Type":"batch",
 "Meta":{"tug.sigstore":%q},
 "TaskGroups":[{"Name":"main","Tasks":[{
  "Name":"app","Driver":"exec","Config":{"command":"local/before-admission","args":["--version"]},
  "Artifacts":[
   {"GetterSource":%q,"GetterMode":"file","RelativeDest":"local/app","GetterOptions":{"checksum":%q}},
   {"GetterSource":"https://example.test/app.bundle","GetterMode":"file","RelativeDest":"local/app.bundle"}
  ]
 }]}]
}`, annotation, releasePrefix+"v1/tool-amd64", "sha256:"+strings.Repeat("c", 64))
	assertVerified := func(t *testing.T, job *api.Job) {
		t.Helper()
		if job == nil || len(job.TaskGroups) != 1 || len(job.TaskGroups[0].Tasks) != 2 {
			t.Fatalf("expected a verifier and workload, got %+v", job)
		}
		tasks := job.TaskGroups[0].Tasks
		workloadIndex := slices.IndexFunc(tasks, func(task *api.Task) bool { return task.Name == "app" })
		if workloadIndex < 0 {
			t.Fatal("rendered job lost the declared workload task")
		}
		workload, verifier := tasks[workloadIndex], tasks[1-workloadIndex]
		if verifier.Driver != "docker" || verifier.Config["image"] != verifierImage ||
			verifier.Lifecycle == nil || verifier.Lifecycle.Hook != api.TaskLifecycleHookPrestart || verifier.Lifecycle.Sidecar {
			t.Fatalf("expected an injected prestart verification task, got %+v", verifier)
		}
		if workload.Config["command"] != "../bin/sh" ||
			!strings.Contains(fmt.Sprint(workload.Config["args"]), "/bin/sha256sum") ||
			!strings.Contains(fmt.Sprint(workload.Config["args"]), "--version") {
			t.Fatalf("expected a runtime hash guard that preserves workload arguments, got %+v", workload.Config)
		}
		allArtifacts := append(slices.Clone(workload.Artifacts), verifier.Artifacts...)
		hasPinnedBinary := slices.ContainsFunc(allArtifacts, func(artifact *api.TaskArtifact) bool {
			return artifact.GetterSource != nil && *artifact.GetterSource == releasePrefix+"v2/tool-amd64" &&
				artifact.GetterOptions["checksum"] == "sha256:"+digest
		})
		if !hasPinnedBinary {
			t.Fatal("artifact pin did not apply to the rendered job")
		}
	}
	for _, tc := range []struct {
		name string
		file string
	}{
		{"workload", "app.nomad.json"},
		{"hook", "pre-sync-app.nomad.json"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			writeManifest(t, dir, tc.file, job)
			writeManifest(t, dir, "app.var.hcl", `variable "app" { items = { value = "demo" } }`)
			app := spec.Application{Name: "app", Source: spec.Source{RepoURL: "git"}, SyncPolicy: spec.SyncPolicy{Automated: true}}
			sim := newFakeNomad()
			backend := sim.backend()
			jobs := &binaryVerificationPlanJobs{hookJobs: &hookJobs{fakeJobsAPI: &fakeJobsAPI{sim}}}
			backend.Jobs = jobs
			rec := reconciler.NewApplicationReconciler(reconciler.NewStaticAppProvider(app), staticCheckout{dir, testRevision}, backend, store.NewMemoryStore(), nil)
			rec.Admission = mutation
			rec.ArtifactPins = artifactPins(t, "v2")
			unconfigured := rec.ConfigurationDigest(app)
			rec.BinaryVerification = verification

			ctx := t.Context()
			if _, err := rec.QueueSync(ctx, "default", app.Name, testRevision, unconfigured, reconciler.OperationActor{Subject: "operator"}); !errors.Is(err, reconciler.ErrSyncConflict) {
				t.Fatalf("queued sync from a stale preview: %v", err)
			}
			preview, err := rec.Plan(ctx, app)
			if err != nil {
				t.Fatal(err)
			}
			if tc.name == "workload" {
				assertVerified(t, jobs.planned)
			} else {
				if len(preview.Bundle.Hooks) != 1 {
					t.Fatalf("expected one hook, got %d", len(preview.Bundle.Hooks))
				}
				assertVerified(t, preview.Bundle.Hooks[0].Job)
			}
			if _, err := rec.Reconcile(ctx, applicationRequest(app)); err != nil {
				t.Fatal(err)
			}
			if len(sim.jobs) != 1 {
				t.Fatalf("registered %d jobs, want 1", len(sim.jobs))
			}
			for _, registered := range sim.jobs {
				assertVerified(t, registered)
			}
		})
	}
}
