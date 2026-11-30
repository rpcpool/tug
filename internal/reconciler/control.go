package reconciler

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/rpcpool/triton/internal/spec"
	"github.com/rpcpool/triton/internal/store"
)

var (
	ErrInvalidRolloutAction = errors.New("invalid rollout action")
	ErrRolloutHeld          = errors.New("application rollout is paused or revision is cancelled")
	errCancelledRevision    = errors.New("rollout revision is cancelled")
)

// ControlRollout persists a request for one application. The target's
// reconciliation lock makes the control take effect between passes.
func (r *ApplicationReconciler) ControlRollout(ctx context.Context, namespace, name, action, actor string, groups ...string) error {
	switch action {
	case "pause", "resume", "cancel":
	default:
		return ErrInvalidRolloutAction
	}
	if r.Store == nil || actor == "" {
		return ErrOperationDenied
	}
	if namespace == "" {
		namespace = "default"
	}
	defer r.lockApplication(namespace + "/" + name)()
	app, err := r.Apps.GetApplication(ctx, namespace, name)
	if err != nil {
		return err
	}
	if app == nil {
		return ErrApplicationMissing
	}
	app.ApplyDefaults()
	if r.Projects.ValidateApplication(*app) != nil || !r.Projects.Allows(app.Project, spec.ActionRollout, groups) {
		return ErrOperationDenied
	}
	status, err := r.Store.GetStatus(ctx, app.Namespace, app.Name)
	if err != nil {
		return err
	}
	if status == nil {
		status = &store.ApplicationStatus{Application: app.Name, Namespace: app.Namespace,
			Project: app.Project, ApplicationSet: app.ApplicationSet, RegionalDeployment: app.RegionalDeployment,
			DestinationNamespace: app.Destination.Namespace, DestinationRegion: app.Destination.Region,
			TargetRevision: app.Source.TargetRevision, SyncStatus: store.SyncStatusUnknown, HealthStatus: store.HealthStatusUnknown}
	}

	if r.Projects.Configured() && !status.ProjectMatches(app.Project) {
		return ErrOperationDenied
	}

	control := status.RolloutControl
	now := time.Now().UTC()
	revision := status.RolloutRevision
	if status.PendingSync != nil {
		revision = status.PendingSync.Revision
	}
	switch action {
	case "pause":
		if control != nil && control.State == store.RolloutPaused {
			return nil
		}
		status.RolloutControl = &store.RolloutControl{State: store.RolloutPaused, Revision: revision, Actor: actor, UpdatedAt: now}
		if status.PendingSync != nil {
			status.PendingSync.Phase = "Paused"
		}
	case "resume":
		if control == nil {
			return nil
		}
		if pending := status.PendingSync; control.State == store.RolloutPaused && pending != nil {
			pending.PausedFor += max(0, now.Sub(control.UpdatedAt))
			pending.Phase = "Queued"
		}
		status.RolloutControl = nil
	case "cancel":
		if revision == "" {
			if r.Fetcher == nil {
				return errors.New("git fetcher is not configured")
			}
			checkout, err := r.Fetcher.Fetch(ctx, app.Source)
			if err != nil {
				return fmt.Errorf("resolve revision for cancellation: %w", err)
			}
			revision = checkout.Revision
			checkout.Release()
			if revision == "" {
				return errors.New("rollout has no resolved revision to cancel")
			}
		}
		if control != nil && control.State == store.RolloutCancelled && control.Revision == revision {
			return nil
		}
		status.RolloutControl = &store.RolloutControl{State: store.RolloutCancelled, Revision: revision, Actor: actor, UpdatedAt: now}
		if status.PendingSync != nil {
			op := *status.PendingSync
			op.Phase = "Cancelled"
			op.Message = "rollout cancelled by " + actor
			finishOperation(status, op, now)
		}
	}
	status.UpdatedAt = now

	// Serialize control publication with regional slot admission.
	r.rolloutMu.Lock()
	defer r.rolloutMu.Unlock()
	return r.Store.PutStatus(ctx, *status)
}
