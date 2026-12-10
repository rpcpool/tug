package reconciler

import (
	"context"
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/spec"
	"github.com/rpcpool/triton/internal/store"
)

const hookTimeout = 15 * time.Minute

func (r *ApplicationReconciler) runHooks(ctx context.Context, app spec.Application, report *PlanReport, phase string) error {
	for _, hook := range report.Bundle.Hooks {
		if hook.Phase != phase {
			continue
		}
		name := *hook.Job.ID
		runHash := sha256.Sum256([]byte(strings.Join([]string{app.KeyName(), app.Destination.Region, report.hookRun, phase, name, hook.Hash}, "\x00")))
		id := fmt.Sprintf("tug-hook-%x", runHash[:12])
		idx := slices.IndexFunc(report.hooks, func(s store.HookStatus) bool { return s.JobID == id })
		if idx < 0 {
			report.hooks = append(report.hooks, store.HookStatus{Phase: phase, Name: name, JobID: id})
			idx = len(report.hooks) - 1
		}
		status := &report.hooks[idx]
		switch status.State {
		case "Succeeded":
			continue
		case "Failed":
			if hook.ContinueOnFailure {
				continue
			}
			return fmt.Errorf("%s hook %q failed", phase, name)
		}
		jobs := r.Nomad.jobsForRegion(app.Destination.Region)
		backend, ok := jobs.(jobRolloutReader)
		if !ok {
			return fmt.Errorf("Nomad job allocation reads are required for deploy hooks")
		}
		job := cloneJob(hook.Job)
		job.ID, job.Name = &id, &id
		job.Meta = stampOwnershipMeta(job.Meta, app, report.Revision)
		q := (&api.QueryOptions{Namespace: *job.Namespace, Region: app.Destination.Region}).WithContext(ctx)
		w := (&api.WriteOptions{Namespace: *job.Namespace, Region: app.Destination.Region}).WithContext(ctx)
		live, _, err := jobs.Info(id, q)
		if err != nil && !isNotFoundErr(err) {
			return err
		}
		if live == nil {
			if status.State == "Running" {
				// The job existed in this operation and has since disappeared. Running it
				// again could repeat a migration whose outcome is now unknown.
				status.State = "Failed"
			} else {
				var plan *api.JobPlanResponse
				if r.jobPlanRequired(app) {
					var planErr error
					plan, _, planErr = jobs.Plan(job, true, w)
					if planErr != nil {
						return fmt.Errorf("Nomad job plan unavailable for %s hook %q", phase, name)
					}
				}
				entry := DiffEntry{Resource: store.ResourceRef{Namespace: *job.Namespace, Name: name}}
				r.checkJob(ctx, app, &entry, job, plan, r.Admission.VerifyImages)
				if err := entry.validationError(); err != nil {
					return fmt.Errorf("%s hook: %w", phase, err)
				}
				if _, err := r.registerOwnedJob(job, nil, w); err != nil {
					return err
				}
				status.State = "Running"
			}
		} else {
			if !isOwnedByApp(live.Meta, app) {
				return fmt.Errorf("hook job %q is owned by another application", id)
			}
			health, err := waveAllocationHealth(backend, q, live, store.HealthStatusProgressing)
			if err != nil {
				return err
			}
			switch {
			case health == store.HealthStatusHealthy:
				status.State = "Succeeded"
			case health == store.HealthStatusDegraded || (live.SubmitTime != nil && *live.SubmitTime > 0 && time.Since(time.Unix(0, *live.SubmitTime)) > hookTimeout):
				status.State = "Failed"
			default:
				status.State = "Running"
			}
		}
		switch status.State {
		case "Failed":
			if !hook.ContinueOnFailure {
				return fmt.Errorf("%s hook %q failed", phase, name)
			}
		case "Running":
			report.waitingHook = fmt.Sprintf("waiting for %s hook %s", phase, name)
			report.SyncStatus = store.SyncStatusOutOfSync
			report.HealthStatus = store.HealthStatusProgressing
			return nil
		}
	}
	return nil
}
