package reconciler

import (
	"context"
	"fmt"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"

	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/spec"
	"github.com/rpcpool/triton/internal/store"
)

var wavePrefix = regexp.MustCompile(`^wave-(-?[0-9]+)-`)

type waveResource struct {
	file  string
	key   string
	wave  int
	apply func(bool) (DiffEntry, error)
}

// syncWaves applies all resources in a wave before checking its jobs. A stable
// sort preserves kind and file order within each wave.
func (r *ApplicationReconciler) syncWaves(ctx context.Context, app spec.Application, report *PlanReport, apply bool) error {
	bundle := report.Bundle
	var resources []waveResource
	resourceKey := func(kind store.ResourceKind, namespace, name string) string {
		return store.ResourceRef{Kind: kind, Namespace: namespace, Name: name}.Key()
	}
	for _, m := range bundle.Namespaces {
		resources = append(resources, waveResource{
			file: m.File,
			key:  resourceKey(store.ResourceKindNamespace, "global", m.Namespace.Name),
			apply: func(apply bool) (DiffEntry, error) {
				return r.reconcileNamespace(ctx, app, report.Revision, m, apply, report.previous)
			},
		})
	}
	for _, m := range bundle.Quotas {
		resources = append(resources, waveResource{
			file: m.File,
			key:  resourceKey(store.ResourceKindQuota, "global", m.Quota.Name),
			apply: func(apply bool) (DiffEntry, error) {
				return r.reconcileQuota(ctx, app, report.Revision, m, apply, report.previous)
			},
		})
	}
	for _, m := range bundle.Volumes {
		resources = append(resources, waveResource{
			file: m.File,
			key:  resourceKey(store.ResourceKindVolume, m.Volume.Namespace, m.Volume.ID),
			apply: func(apply bool) (DiffEntry, error) {
				return r.reconcileVolume(ctx, app, report.Revision, m, apply, report.previous)
			},
		})
	}
	for _, m := range bundle.Variables {
		resources = append(resources, waveResource{
			file: m.File,
			key:  resourceKey(store.ResourceKindVariable, m.Variable.Namespace, m.Variable.Path),
			apply: func(apply bool) (DiffEntry, error) {
				return r.reconcileVariable(ctx, app, report.Revision, m, apply, report.previous)
			},
		})
	}
	for _, m := range bundle.Jobs {
		resources = append(resources, waveResource{
			file: m.File,
			key:  resourceKey(store.ResourceKindJob, *m.Job.Namespace, *m.Job.ID),
			apply: func(apply bool) (DiffEntry, error) {
				return r.reconcileJob(ctx, app, report.Revision, m, apply, report.dryRun, report.previous, r.Admission.VerifyImages)
			},
		})
	}

	for i := range resources {
		if wave, ok := bundle.Waves[resources[i].key]; ok {
			resources[i].wave = wave
			continue
		}
		matches := wavePrefix.FindStringSubmatch(filepath.Base(resources[i].file))
		if matches != nil {
			wave, err := strconv.Atoi(matches[1])
			if err != nil {
				return fmt.Errorf("invalid sync wave in %s: %w", resources[i].file, err)
			}
			resources[i].wave = wave
		}
	}
	sort.SliceStable(resources, func(i, j int) bool { return resources[i].wave < resources[j].wave })

	for start := 0; start < len(resources); {
		wave := resources[start].wave
		end := start
		for end < len(resources) && resources[end].wave == wave {
			entry, err := r.reconcileWaveResource(app, resources[end], apply)
			if err != nil {
				return err
			}
			entry.Wave = wave
			report.Entries = append(report.Entries, entry)
			end++
		}
		if apply && (end < len(resources) || report.waitFinalWave) {
			for i := start; i < end; i++ {
				entry := &report.Entries[i]
				if entry.Resource.Kind != store.ResourceKindJob {
					continue
				}
				health, err := r.waveJobHealth(ctx, app, *entry)
				if err != nil {
					return fmt.Errorf("check rollout for %s: %w", entry.Resource.Key(), err)
				}
				entry.Resource.Health = health
				if health != store.HealthStatusHealthy {
					report.waitingWave = &wave
				}
			}
			if report.waitingWave != nil {
				report.SyncStatus = store.SyncStatusOutOfSync
				report.HealthStatus = store.HealthStatusProgressing
				return nil
			}
		}
		start = end
	}
	return nil
}

type jobRolloutReader interface {
	LatestDeployment(string, *api.QueryOptions) (*api.Deployment, *api.QueryMeta, error)
	Allocations(string, bool, *api.QueryOptions) ([]*api.AllocationListStub, *api.QueryMeta, error)
}

func (r *ApplicationReconciler) waveJobHealth(ctx context.Context, app spec.Application, entry DiffEntry) (store.HealthStatusCode, error) {
	jobs := r.Nomad.jobsForRegion(app.Destination.Region)
	if entry.Drifted || jobs == nil {
		// Recheck on the next pass, when Nomad has had time to process the
		// evaluation. A rolling job can still report running right after registration.
		return store.HealthStatusProgressing, nil
	}
	q := (&api.QueryOptions{Namespace: entry.Resource.Namespace, Region: app.Destination.Region}).WithContext(ctx)
	job, _, err := jobs.Info(entry.Resource.Name, q)
	if err != nil {
		return store.HealthStatusUnknown, err
	}
	health := computeJobHealth(job)
	if job == nil || (job.Stop != nil && *job.Stop) {
		return health, nil
	}
	if job.IsPeriodic() || job.IsParameterized() {
		// These jobs are registered definitions. They have no ongoing rollout.
		return store.HealthStatusHealthy, nil
	}
	reader, ok := jobs.(jobRolloutReader)
	if !ok {
		return health, nil
	}
	deployment, _, err := reader.LatestDeployment(entry.Resource.Name, q)
	if err != nil && !isNotFoundErr(err) {
		return store.HealthStatusUnknown, err
	}
	if deployment != nil && job.Version != nil && deployment.JobVersion == *job.Version &&
		(job.CreateIndex == nil || deployment.JobCreateIndex == *job.CreateIndex) {
		switch deployment.Status {
		case api.DeploymentStatusSuccessful:
			return health, nil
		case api.DeploymentStatusFailed, api.DeploymentStatusCancelled:
			return store.HealthStatusDegraded, nil
		default:
			return store.HealthStatusProgressing, nil
		}
	}
	return waveAllocationHealth(reader, q, job, health)
}

// Jobs without a deployment still need current allocations. Batch jobs can
// finish before Tug next polls, so a completed batch allocation is healthy.
func waveAllocationHealth(reader jobRolloutReader, q *api.QueryOptions, job *api.Job, health store.HealthStatusCode) (store.HealthStatusCode, error) {
	if job.Version == nil {
		return health, nil
	}
	allocations, _, err := reader.Allocations(*job.ID, false, q)
	if err != nil {
		return store.HealthStatusUnknown, err
	}

	batch := job.Type != nil && (*job.Type == api.JobTypeBatch || *job.Type == api.JobTypeSysbatch)
	system := job.Type != nil && (*job.Type == api.JobTypeSystem || *job.Type == api.JobTypeSysbatch)
	ready := make(map[string]int)
	for _, alloc := range allocations {
		if alloc.JobVersion != *job.Version || alloc.NextAllocation != "" ||
			(!batch && alloc.DesiredStatus != api.AllocDesiredStatusRun) {
			continue
		}
		if alloc.ClientStatus == api.AllocClientStatusFailed || alloc.ClientStatus == api.AllocClientStatusLost {
			return store.HealthStatusDegraded, nil
		}
		if batch && alloc.ClientStatus == api.AllocClientStatusComplete ||
			!batch && alloc.ClientStatus == api.AllocClientStatusRunning && alloc.DesiredStatus == api.AllocDesiredStatusRun {
			ready[alloc.TaskGroup]++
		} else if alloc.DesiredStatus == api.AllocDesiredStatusRun {
			return store.HealthStatusProgressing, nil
		}
	}
	for _, group := range job.TaskGroups {
		if group.Name != nil && group.Count != nil && ready[*group.Name] < *group.Count {
			return store.HealthStatusProgressing, nil
		}
	}
	if system && health != store.HealthStatusHealthy && !batch {
		return health, nil
	}
	return store.HealthStatusHealthy, nil
}

// Retain inventory for resources we did not reach while a wave was pending
// or a reconcile failed. Otherwise the next pass could lose track of orphans.
func (report *PlanReport) managedResources(retainUnvisited bool) []store.ResourceRef {
	var resources []store.ResourceRef
	visited := make(map[string]bool)
	for _, entry := range report.Entries {
		if !entry.owned && !entry.Pruned {
			continue
		}
		visited[entry.Resource.Key()] = true
		if !entry.Pruned {
			resources = append(resources, entry.Resource)
		}
	}
	if retainUnvisited && report.previous != nil {
		for _, previous := range report.previous.ManagedResources {
			if !visited[previous.Key()] {
				resources = append(resources, previous)
			}
		}
	}
	return resources
}
