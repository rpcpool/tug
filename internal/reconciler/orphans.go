package reconciler

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/rpcpool/triton/internal/spec"
	"github.com/rpcpool/triton/internal/store"
)

func (report *PlanReport) unprunedResources() []store.ResourceRef {
	pruned := make(map[string]bool)
	for _, entry := range report.Entries {
		if entry.Pruned {
			pruned[entry.Resource.Key()] = true
		}
	}
	var out []store.ResourceRef
	for _, ref := range report.Orphaned {
		if !pruned[ref.Key()] {
			out = append(out, ref)
		}
	}
	return out
}

// MarkOrphans records generated applications missing from the latest successful catalog read.
func (r *ApplicationReconciler) MarkOrphans(ctx context.Context, apps []spec.Application) error {
	if r.Store == nil {
		return nil
	}
	active := make(map[string]bool, len(apps))
	for _, app := range apps {
		active[app.KeyName()] = true
	}
	statuses, err := r.Store.ListStatuses(ctx)
	if err != nil {
		return err
	}
	for _, status := range statuses {
		key := status.Namespace + "/" + status.Application
		if generatedOrigin(status) == "" || active[key] || status.Orphaned || status.Retained {
			continue
		}
		unlock := r.lockApplication(key)
		current, err := r.Store.GetStatus(ctx, status.Namespace, status.Application)
		if err == nil && current != nil && generatedOrigin(*current) != "" && !current.Orphaned && !current.Retained {
			current.Orphaned = true
			current.OrphanedResources = slices.Clone(current.ManagedResources)
			current.Message = generatedOrigin(*current) + " application removed; select retain or delete"
			current.UpdatedAt = time.Now().UTC()
			if current.PendingSync != nil {
				advanceOperation(current, *current.PendingSync, nil, ErrApplicationMissing)
			}
			err = r.Store.PutStatus(ctx, *current)
		}
		unlock()
		if err != nil {
			return err
		}
	}
	return nil
}

// ResolveOrphan explicitly retains or removes an absent target's owned inventory.
func (r *ApplicationReconciler) ResolveOrphan(ctx context.Context, ns, name string, remove bool, groups ...string) error {
	if r.Store == nil {
		return errors.New("status store is required")
	}
	defer r.lockApplication(ns + "/" + name)()
	app, err := r.Apps.GetApplication(ctx, ns, name)
	if err != nil {
		return err
	}
	if app != nil {
		return ErrSyncConflict
	}
	status, err := r.Store.GetStatus(ctx, ns, name)
	if err != nil {
		return err
	}
	if status == nil || !status.Orphaned {
		return ErrApplicationMissing
	}
	action := spec.ActionOrphanRetain
	if remove {
		action = spec.ActionOrphanDelete
	}
	if (r.Projects.Configured() && status.Project == "") || !r.Projects.Allows(status.Project, action, groups) {
		return ErrOperationDenied
	}
	if !remove {
		status.Retained = true
		status.Orphaned = false
		status.Message = generatedOrigin(*status) + " application removed and resources retained"
		status.UpdatedAt = time.Now().UTC()
		return r.Store.PutStatus(ctx, *status)
	}
	owner := spec.Application{Name: name, Namespace: ns, Project: status.Project,
		Destination: spec.Destination{Namespace: status.DestinationNamespace, Region: status.DestinationRegion}}
	owner.ApplyDefaults()
	resources := slices.Clone(status.ManagedResources)
	slices.SortStableFunc(resources, func(a, b store.ResourceRef) int { return pruneRank(a.Kind) - pruneRank(b.Kind) })
	for _, ref := range resources {
		if err := r.pruneResource(ctx, owner, ref); err != nil {
			return fmt.Errorf("delete %s: %w", ref.Key(), err)
		}
		status.ManagedResources = slices.DeleteFunc(status.ManagedResources, func(item store.ResourceRef) bool { return item.Key() == ref.Key() })
		status.OrphanedResources = slices.Clone(status.ManagedResources)
		status.InventoryDigest = store.ComputeInventoryDigest(status.ManagedResources)
		if err := r.Store.PutStatus(ctx, *status); err != nil {
			return err
		}
	}
	return r.Store.DeleteStatus(ctx, ns, name)
}

func generatedOrigin(status store.ApplicationStatus) string {
	if status.RegionalDeployment != "" {
		return "RegionalDeployment"
	}
	if status.ApplicationSet != "" {
		return "ApplicationSet"
	}
	return ""
}

func pruneRank(kind store.ResourceKind) int {
	switch kind {
	case store.ResourceKindJob:
		return 0
	case store.ResourceKindNamespace:
		return 2
	case store.ResourceKindQuota:
		return 3
	default:
		return 1
	}
}
