package reconciler_test

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/admission"
	"github.com/rpcpool/triton/internal/reconciler"
	"github.com/rpcpool/triton/internal/spec"
	"github.com/rpcpool/triton/internal/store"
)

func TestAdmissionMutatesBeforePinningAndPlanning(t *testing.T) {
	dir := t.TempDir()
	writeManifest(t, dir, "app.nomad.json", `{
 "ID": "app",
 "Namespace": "workloads",
 "TaskGroups": [{"Name": "main", "Count": 1, "Tasks": [{"Name": "setup", "Artifacts": []}]}]
}`)
	cfg, err := admission.Parse(fmt.Sprintf(`{"mutations":[{"match":{
 "project":"compute","namespace":"workloads","job":"app","group":"main"
},"patch":[
 {"op":"replace","path":"/Count","value":2},
 {"op":"replace","path":"/Tasks/0/Artifacts","value":[{"GetterSource":%q}]}
]}]}`, releasePrefix+"v1/tool-amd64"))
	if err != nil {
		t.Fatal(err)
	}
	app := spec.Application{Name: "app", Project: "compute", Source: spec.Source{RepoURL: "git"}, SyncPolicy: spec.SyncPolicy{Automated: true}}
	sim := newFakeNomad()
	backend := sim.backend()
	jobs := &artifactPlanJobs{fakeJobsAPI: &fakeJobsAPI{sim}}
	backend.Jobs = jobs
	rec := reconciler.NewApplicationReconciler(reconciler.NewStaticAppProvider(app), staticCheckout{dir, testRevision}, backend, store.NewMemoryStore(), nil)
	rec.ArtifactPins = artifactPins(t, "v2")
	unmutated := rec.ConfigurationDigest(app)
	rec.Admission = cfg

	ctx := t.Context()
	if _, err := rec.QueueSync(ctx, "default", app.Name, testRevision, unmutated, reconciler.OperationActor{Subject: "operator"}); !errors.Is(err, reconciler.ErrSyncConflict) {
		t.Fatalf("queued sync from a stale preview: %v", err)
	}
	if _, err := rec.Plan(ctx, app); err != nil {
		t.Fatal(err)
	}
	if _, err := rec.Reconcile(ctx, applicationRequest(app)); err != nil {
		t.Fatal(err)
	}
	planned := jobs.planned.TaskGroups[0]
	registered := sim.jobs["workloads/app"].TaskGroups[0]
	for _, group := range []*api.TaskGroup{planned, registered} {
		if *group.Count != 2 || len(group.Tasks[0].Artifacts) != 1 {
			t.Fatalf("admission did not mutate task group: %+v", group)
		}
		artifact := group.Tasks[0].Artifacts[0]
		if *artifact.GetterSource != releasePrefix+"v2/tool-amd64" ||
			artifact.GetterOptions["checksum"] != "sha256:"+strings.Repeat("a", 64) {
			t.Fatalf("artifact pin did not apply after admission: %+v", artifact)
		}
	}
}

func TestAdmissionBlocksUnpinnedImages(t *testing.T) {
	const imageJob = `{
 "ID": "app",
 "Type": "batch",
 "Namespace": "workloads",
 "TaskGroups": [{"Name": "main", "Tasks": [{
  "Name": "binary", "Driver": "docker", "Config": {"image": "registry.example.com/team/app:latest"}
 }]}]
}`
	cfg, err := admission.Parse(`{"cosign_images":[{
 "match":{"project":"compute","namespace":"workloads","job":"app","group":"main"},
 "image_prefix":"registry.example.com/team/",
 "certificate_identity":"builder@example.com",
 "certificate_oidc_issuer":"https://issuer.example.com"
}]}`)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		file string
	}{
		{"job", "app.nomad.json"},
		{"hook", "pre-sync-app.nomad.json"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			writeManifest(t, dir, tc.file, imageJob)
			writeManifest(t, dir, "app.var.hcl", `variable "app" { items = { value = "demo" } }`)
			app := spec.Application{Name: "app", Project: "compute", Source: spec.Source{RepoURL: "git"}, SyncPolicy: spec.SyncPolicy{Automated: true}}
			sim := newFakeNomad()
			backend := sim.backend()
			backend.Jobs = &hookJobs{fakeJobsAPI: &fakeJobsAPI{sim}}
			rec := reconciler.NewApplicationReconciler(reconciler.NewStaticAppProvider(app), staticCheckout{dir, testRevision}, backend, store.NewMemoryStore(), nil)
			rec.Admission = cfg
			ctx := t.Context()
			preview, err := rec.Plan(ctx, app)
			if err != nil {
				t.Fatal(err)
			}
			if tc.name == "hook" && !preview.CheckHooks {
				t.Fatal("preview did not flag hook admission checks")
			}
			if tc.name == "job" {
				explainsDenial := slices.ContainsFunc(preview.Entries, func(entry reconciler.DiffEntry) bool {
					return entry.Blocked && strings.Contains(entry.ValidationMessage, "digest")
				})
				if !explainsDenial {
					t.Fatalf("preview did not explain image denial: %+v", preview.Entries)
				}
			}
			if _, err := rec.Reconcile(ctx, applicationRequest(app)); err == nil || !strings.Contains(err.Error(), "digest") {
				t.Fatalf("expected an image admission denial, got %v", err)
			}
			if sim.jobRegCount != 0 {
				t.Fatal("Nomad registered a job that failed image admission")
			}
		})
	}
}
