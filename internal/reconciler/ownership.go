package reconciler

import (
	"context"
	"fmt"

	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/spec"
	"github.com/rpcpool/triton/internal/store"
)

type resourceClaim struct {
	appKey      string
	createIndex uint64
}

func resourceAddress(ref store.ResourceRef, region string) string {
	switch ref.Kind {
	case store.ResourceKindNamespace, store.ResourceKindQuota:
		// Nomad replicates these resources across federated regions.
		region = ""
	}
	return region + "/" + ref.Key()
}

func (r *ApplicationReconciler) reconcileWaveResource(app spec.Application, resource waveResource, apply bool) (DiffEntry, error) {
	// Serialize observe-and-write operations across applications in this
	// controller. The claim bridges the interval until inventory is persisted.
	r.resourceWriteMu.Lock()
	defer r.resourceWriteMu.Unlock()
	entry, err := resource.apply(apply)
	if !entry.owned || err != nil || !apply {
		return entry, err
	}
	if r.resourceClaims == nil {
		r.resourceClaims = make(map[string]resourceClaim)
	}
	r.resourceClaims[resourceAddress(entry.Resource, app.Destination.Region)] = resourceClaim{
		appKey: app.KeyName(), createIndex: entry.Resource.CreateIndex,
	}
	return entry, nil
}

type ownershipState struct {
	owned    bool
	conflict error
}

// determineOwnership combines a live ownership stamp (where available) with
// the recorded resource incarnation. A declaration never authorizes taking a
// resource away from another Tug application.
func (r *ApplicationReconciler) determineOwnership(ctx context.Context, app spec.Application, previous *store.ApplicationStatus, ref store.ResourceRef, liveIndex uint64, meta map[string]string, annotated bool) ownershipState {
	conflict := func(reason string) ownershipState {
		return ownershipState{conflict: fmt.Errorf("%s: %s", ref.Key(), reason)}
	}
	if annotated && hasOwnershipMeta(meta) && !isOwnedByApp(meta, app) {
		return conflict("live ownership metadata belongs to another application")
	}
	managedBy := func(key string) string {
		if r.Projects.Configured() {
			return "already managed by another application"
		}
		return "already managed by " + key
	}
	var savedIndex uint64
	if previous != nil {
		for _, item := range previous.ManagedResources {
			if item.Key() == ref.Key() {
				savedIndex = item.CreateIndex
				break
			}
		}
	}
	address := resourceAddress(ref, app.Destination.Region)
	if claim, ok := r.resourceClaims[address]; ok {
		if claim.appKey != app.KeyName() && (claim.createIndex == 0 || claim.createIndex == liveIndex) {
			return conflict(managedBy(claim.appKey))
		}
		if claim.appKey == app.KeyName() && savedIndex == 0 {
			savedIndex = claim.createIndex
		}
	}
	matchesIndex := savedIndex != 0 && liveIndex == savedIndex
	owned := matchesIndex
	if annotated {
		owned = isOwnedByApp(meta, app) && (savedIndex == 0 || matchesIndex)
	}
	if owned {
		return ownershipState{owned: true}
	}
	if !app.SyncPolicy.Adopt {
		return conflict("resource is unowned or was replaced; explicit sync_policy.adopt is required")
	}
	if r.Store != nil {
		statuses, err := r.Store.ListStatuses(ctx)
		if err != nil {
			reason := "could not verify adoption against application inventory"
			if !r.Projects.Configured() {
				reason += ": " + err.Error()
			}
			return conflict(reason)
		}
		for _, status := range statuses {
			otherKey := status.Namespace + "/" + status.Application
			if otherKey == app.KeyName() {
				continue
			}
			for _, item := range status.ManagedResources {
				// A legacy inventory without an index still blocks adoption
				// until another reconcile or an operator resolves ownership.
				if resourceAddress(item, status.DestinationRegion) == address &&
					(item.CreateIndex == 0 || item.CreateIndex == liveIndex) {
					return conflict(managedBy(otherKey))
				}
			}
		}
	}
	return ownershipState{}
}

func hasOwnershipMeta(meta map[string]string) bool {
	return meta[MetaManagedBy] == MetaManagedByValue || meta[MetaApp] != "" || meta[MetaAppNamespace] != ""
}

func ownershipConflict(ref store.ResourceRef, err error, apply bool) (DiffEntry, error) {
	if apply {
		return DiffEntry{}, err
	}
	ref.Sync = store.SyncStatusOutOfSync
	ref.Health = store.HealthStatusDegraded
	ref.Message = err.Error()
	return DiffEntry{Resource: ref, Drifted: true, Details: ref.Message}, nil
}

func indexValue(index *uint64) uint64 {
	if index == nil {
		return 0
	}
	return *index
}

func (r *ApplicationReconciler) validateResource(app spec.Application, ref store.ResourceRef) error {
	namespace := ref.Namespace
	switch ref.Kind {
	case store.ResourceKindNamespace:
		namespace = ref.Name
	case store.ResourceKindQuota:
		namespace = app.Destination.Namespace
	}
	return r.Projects.ValidateResource(app, string(ref.Kind), app.Destination.Region, namespace)
}

func (r *ApplicationReconciler) registerOwnedJob(job, live *api.Job, opts *api.WriteOptions) (*api.JobRegisterResponse, error) {
	jobs := r.Nomad.jobsForRegion(opts.Region)
	if jobs, ok := jobs.(interface {
		EnforceRegister(*api.Job, uint64, *api.WriteOptions) (*api.JobRegisterResponse, *api.WriteMeta, error)
	}); ok {
		index := uint64(0)
		if live != nil {
			index = indexValue(live.JobModifyIndex)
			if index == 0 {
				return nil, fmt.Errorf("live job is missing its modify index")
			}
		}
		response, _, err := jobs.EnforceRegister(job, index, opts)
		return response, err
	}
	response, _, err := jobs.Register(job, opts)
	return response, err
}
