package reconciler

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/rpcpool/triton/internal/spec"
	"github.com/rpcpool/triton/internal/store"
)

func (r *ApplicationReconciler) authorizeRollout(ctx context.Context, app spec.Application, report *PlanReport) error {
	if app.RegionalDeployment == "" || app.Rollout == nil {
		return nil
	}
	if r.Store == nil {
		return fmt.Errorf("progressive rollout requires a status store")
	}
	r.rolloutMu.Lock()
	defer r.rolloutMu.Unlock()
	statuses, err := r.Store.ListStatuses(ctx)
	if err != nil {
		return err
	}
	byRegion := make(map[string]store.ApplicationStatus)
	held := make(map[string]store.RolloutControlState)
	for _, status := range statuses {
		if status.Namespace != app.Namespace || status.RegionalDeployment != app.RegionalDeployment || status.Orphaned || status.Retained {
			continue
		}
		if status.RolloutControl.Holds(report.Revision) {
			held[status.DestinationRegion] = status.RolloutControl.State
		}
		if status.RolloutRevision == report.Revision && status.RolloutFingerprint == report.rolloutFingerprint {
			byRegion[status.DestinationRegion] = status
		}
	}
	region := app.Destination.Region
	for _, group := range app.Rollout.Groups {
		if !slices.Contains(group.Regions, region) {
			for _, earlier := range group.Regions {
				if state := held[earlier]; state != "" {
					report.waitingRollout = fmt.Sprintf("waiting for rollout group %s: region %s is %s", group.Name, earlier, strings.ToLower(string(state)))
					return nil
				}
				if !rolloutHealthy(byRegion[earlier]) {
					report.waitingRollout = fmt.Sprintf("waiting for rollout group %s: region %s has not completed", group.Name, earlier)
					return nil
				}
			}
			continue
		}
		existing := byRegion[region]
		if existing.RolloutStarted {
			report.rolloutStarted = true
			return nil
		}
		available := group.MaxParallel
		var occupying []string
		for _, member := range group.Regions {
			st := byRegion[member]
			if st.RolloutStarted && (!rolloutHealthy(st) || held[member] != "") {
				available--
				occupying = append(occupying, member)
			}
		}
		var heldReservations []string
		for _, member := range group.Regions {
			if available <= 0 {
				break
			}
			if byRegion[member].RolloutStarted {
				continue
			}
			if member != region {
				available--
				if state := held[member]; state != "" {
					heldReservations = append(heldReservations, fmt.Sprintf("%s (%s)", member, strings.ToLower(string(state))))
				}
				continue
			}
			status := store.ApplicationStatus{}
			if report.previous != nil {
				status = *report.previous
			}
			status.Namespace, status.Application, status.Project = app.Namespace, app.Name, app.Project
			status.RegionalDeployment, status.DestinationRegion, status.DestinationNamespace = app.RegionalDeployment, region, app.Destination.Namespace
			status.ApplicationSet = ""
			status.RolloutRevision, status.RolloutFingerprint, status.RolloutStarted = report.Revision, report.rolloutFingerprint, true
			status.SyncStatus, status.HealthStatus = store.SyncStatusOutOfSync, store.HealthStatusProgressing
			if err := r.Store.PutStatus(ctx, status); err != nil {
				return err
			}
			report.rolloutStarted = true
			return nil
		}
		report.waitingRollout = "waiting for a rollout slot in " + group.Name
		if len(occupying) > 0 {
			report.waitingRollout += ": occupied by " + strings.Join(occupying, ", ")
		}
		if len(heldReservations) > 0 {
			report.waitingRollout += ". Reserved for " + strings.Join(heldReservations, ", ")
		}
		return nil
	}
	return fmt.Errorf("region %q is missing from the rollout", region)
}

func rolloutHealthy(status store.ApplicationStatus) bool {
	return status.RolloutStarted && status.SyncStatus == store.SyncStatusSynced && status.HealthStatus == store.HealthStatusHealthy && status.LastSyncedRevision == status.RolloutRevision
}
