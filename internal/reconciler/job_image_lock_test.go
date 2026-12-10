package reconciler

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/admission"
	"github.com/rpcpool/triton/internal/manifest"
	"github.com/rpcpool/triton/internal/spec"
)

type imageLockJobs struct {
	NomadJobsAPI
	jobs       map[string]*api.Job
	registered map[string]bool
}

func (j *imageLockJobs) Info(id string, _ *api.QueryOptions) (*api.Job, *api.QueryMeta, error) {
	return cloneJob(j.jobs[id]), nil, nil
}

func (j *imageLockJobs) Plan(*api.Job, bool, *api.WriteOptions) (*api.JobPlanResponse, *api.WriteMeta, error) {
	return &api.JobPlanResponse{Diff: &api.JobDiff{Type: "Edited"}}, nil, nil
}

func (j *imageLockJobs) Register(job *api.Job, _ *api.WriteOptions) (*api.JobRegisterResponse, *api.WriteMeta, error) {
	j.registered[*job.ID] = true
	return &api.JobRegisterResponse{}, nil, nil
}

func TestJobImageVerificationReleasesResourceLock(t *testing.T) {
	cfg, err := admission.Parse(`{"cosign_images":[{
 "match":{"job":"signed","group":"main"},
 "image_prefix":"registry.example.com/team/",
 "certificate_identity":"builder@example.com",
 "certificate_oidc_issuer":"https://issuer.example.com"
}]}`)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name      string
		apply     bool
		stale     bool
		cancel    bool
		wantError string
	}{
		{name: "preview"},
		{name: "apply", apply: true},
		{name: "modified during check", apply: true, stale: true, wantError: "changed during image verification"},
		{name: "canceled during check", apply: true, cancel: true, wantError: "context canceled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				app := spec.Application{Name: "signed"}
				app.ApplyDefaults()
				image := "registry.example.com/team/app@sha256:" + strings.Repeat("a", 64)
				desired := &api.Job{
					ID: new("signed"),
					TaskGroups: []*api.TaskGroup{{
						Name:  new("main"),
						Tasks: []*api.Task{{Driver: "docker", Config: map[string]any{"image": image}}},
					}},
				}
				live := cloneJob(desired)
				live.Meta = stampOwnershipMeta(nil, app, "rev0")
				live.CreateIndex, live.JobModifyIndex = new(uint64(1)), new(uint64(2))
				jobs := &imageLockJobs{jobs: map[string]*api.Job{"signed": live}, registered: map[string]bool{}}
				rec := &ApplicationReconciler{Nomad: NomadBackend{Jobs: jobs}, Admission: cfg}

				checking := make(chan *api.Job, 1)
				releaseImages := make(chan struct{})
				defer close(releaseImages)
				verify := func(_ context.Context, _ admission.Context, job *api.Job) error {
					checking <- job
					<-releaseImages
					return nil
				}
				done := make(chan error, 1)
				go func() {
					_, err := rec.reconcileWaveResource(app, waveResource{apply: func(apply bool) (DiffEntry, error) {
						return rec.reconcileJob(ctx, app, "rev1", manifest.JobManifest{Job: desired}, apply, !apply, nil, verify)
					}}, tc.apply)
					done <- err
				}()
				synctest.Wait()
				select {
				case job := <-checking:
					if got := job.TaskGroups[0].Tasks[0].Config["image"]; got != image {
						t.Fatalf("verified image %v, want %s", got, image)
					}
				default:
					t.Fatal("reconciliation did not reach image verification")
				}

				if !rec.resourceWriteMu.TryLock() {
					t.Fatal("the resource write lock is held during image verification")
				}
				rec.resourceWriteMu.Unlock()

				other := spec.Application{Name: "independent"}
				other.ApplyDefaults()
				otherDone := make(chan error, 1)
				go func() {
					_, err := rec.reconcileWaveResource(other, waveResource{apply: func(apply bool) (DiffEntry, error) {
						if tc.stale {
							jobs.jobs["signed"].JobModifyIndex = new(uint64(3))
						}
						return rec.reconcileJob(ctx, other, "rev1", manifest.JobManifest{Job: &api.Job{ID: new("other")}}, apply, false, nil, verify)
					}}, true)
					otherDone <- err
				}()
				synctest.Wait()
				select {
				case err := <-otherDone:
					if err != nil || !jobs.registered["other"] {
						t.Fatalf("independent job did not register: %v", err)
					}
				default:
					t.Fatal("independent job was blocked on image verification")
				}
				if tc.cancel {
					cancel()
				}
				releaseImages <- struct{}{}
				err := <-done
				if tc.wantError == "" && err != nil || tc.wantError != "" && (err == nil || !strings.Contains(err.Error(), tc.wantError)) {
					t.Fatalf("reconciliation error = %v, want %q", err, tc.wantError)
				}
				if want := tc.apply && tc.wantError == ""; jobs.registered["signed"] != want {
					t.Fatalf("registered signed = %t, want %t", jobs.registered["signed"], want)
				}
			})
		})
	}
}
