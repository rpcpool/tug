package reconciler

import (
	"cmp"
	"strings"

	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/operator"
	"github.com/rpcpool/triton/internal/store"
)

// NomadEventMapper maps job events to applications using the reconciled inventory.
func (r *ApplicationReconciler) NomadEventMapper() operator.EventMapper {
	return func(ev api.Event, streamNamespace, streamRegion string) []operator.Key {
		region := cmp.Or(streamRegion, r.Nomad.DefaultJobRegion)
		keys := operator.DefaultNomadEventMapper(ev, streamNamespace, region)
		if len(keys) == 0 || keys[0].Kind != string(store.ResourceKindJob) {
			return nil
		}
		key := keys[0]
		ref := store.ResourceRef{Kind: store.ResourceKindJob, Namespace: key.Namespace, Name: key.Name}
		if owners, tracked := r.eventOwners(ref, key.Region); tracked {
			return owners
		}
		job := nomadEventJob(ev)
		if job == nil || job.ID == nil || *job.ID != key.Name ||
			(job.Namespace != nil && *job.Namespace != "" && *job.Namespace != key.Namespace) {
			return nil
		}
		if job.ParentID != nil && *job.ParentID != "" {
			ref.Name = *job.ParentID
			if owners, tracked := r.eventOwners(ref, key.Region); tracked {
				return owners
			}
		}
		// Regionless controllers use ownership metadata until the inventory is loaded.
		if region == "" && len(r.Nomad.JobRegions) == 0 && ev.Topic == api.TopicJob && job.Meta[MetaApp] != "" {
			return []operator.Key{{
				Kind: KindApplication, Namespace: cmp.Or(job.Meta[MetaAppNamespace], operator.DefaultNamespace), Name: job.Meta[MetaApp],
			}}
		}
		return nil
	}
}

func nomadEventJob(ev api.Event) *api.Job {
	switch ev.Topic {
	case api.TopicJob:
		job, _ := ev.Job()
		return job
	case api.TopicAllocation:
		alloc, err := ev.Allocation()
		if err == nil && alloc != nil {
			return alloc.Job
		}
	}
	return nil
}

// eventOwners reports tracked ambiguity as a match with no eligible owners.
func (r *ApplicationReconciler) eventOwners(ref store.ResourceRef, region string) ([]operator.Key, bool) {
	r.ownerMu.RLock()
	defer r.ownerMu.RUnlock()
	if region != "" || len(r.Nomad.JobRegions) > 0 {
		if owner, ok := r.resourceOwners[resourceAddress(ref, region)]; ok {
			return []operator.Key{owner}, true
		}
		return nil, false
	}
	var unique []operator.Key
	refKey := ref.Key()
	for address, owner := range r.resourceOwners {
		_, key, _ := strings.Cut(address, "/")
		if key != refKey {
			continue
		}
		if len(unique) != 0 {
			return nil, true
		}
		unique = []operator.Key{owner}
	}
	return unique, len(unique) != 0
}

func (r *ApplicationReconciler) replaceEventOwners(app operator.Key, region string, resources []store.ResourceRef) {
	region = cmp.Or(region, r.Nomad.DefaultJobRegion)
	r.ownerMu.Lock()
	defer r.ownerMu.Unlock()
	for _, address := range r.eventAddresses[app] {
		if r.resourceOwners[address] == app {
			delete(r.resourceOwners, address)
		}
	}
	delete(r.eventAddresses, app)
	for _, resource := range resources {
		if resource.Kind == store.ResourceKindJob {
			address := resourceAddress(resource, region)
			r.resourceOwners[address] = app
			r.eventAddresses[app] = append(r.eventAddresses[app], address)
		}
	}
}
