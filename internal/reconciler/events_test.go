package reconciler

import (
	"slices"
	"testing"

	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/operator"
	"github.com/rpcpool/triton/internal/store"
)

func TestNomadEventsMatchRegionNamespaceAndJob(t *testing.T) {
	east := operator.Key{Kind: KindApplication, Namespace: "catalog", Name: "east"}
	west := operator.Key{Kind: KindApplication, Namespace: "catalog", Name: "west"}
	westIsolated := operator.Key{Kind: KindApplication, Namespace: "catalog", Name: "west-isolated"}
	rec := NewApplicationReconciler(nil, nil, NomadBackend{DefaultJobRegion: "east"}, nil, nil)
	shared := store.ResourceRef{Kind: store.ResourceKindJob, Namespace: "shared", Name: "web"}
	isolated := store.ResourceRef{Kind: store.ResourceKindJob, Namespace: "isolated", Name: "web"}
	rec.replaceEventOwners(east, "", []store.ResourceRef{shared})
	rec.replaceEventOwners(west, "west", []store.ResourceRef{shared})
	rec.replaceEventOwners(westIsolated, "west", []store.ResourceRef{isolated})

	mapper := rec.NomadEventMapper()
	check := func(event api.Event, namespace, region string, want ...operator.Key) {
		t.Helper()
		if got := mapper(event, namespace, region); !slices.Equal(got, want) {
			t.Fatalf("topic %s in %s/%s mapped to %v, want %v", event.Topic, region, namespace, got, want)
		}
	}
	job := &api.Job{ID: new("web"), Namespace: new("shared"), Region: new("east"), Meta: map[string]string{
		MetaApp: east.Name, MetaAppNamespace: east.Namespace,
	}}
	jobEvent := api.Event{Topic: api.TopicJob, Payload: map[string]any{"Job": job}}
	check(jobEvent, "shared", "west", west)
	check(jobEvent, "shared", "east", east)
	check(jobEvent, "shared", "", east)
	check(jobEvent, "isolated", "west")
	check(jobEvent, "shared", "unknown")
	check(api.Event{Topic: api.TopicJob, Key: "web"}, "isolated", "west", westIsolated)
	check(api.Event{Topic: api.TopicJob, Key: "web"}, "*", "west")
	check(api.Event{Topic: api.TopicAllocation, Payload: map[string]any{"Allocation": &api.Allocation{Namespace: "shared", JobID: "web"}}}, "shared", "west", west)
	check(api.Event{Topic: api.TopicDeployment, Payload: map[string]any{"Deployment": &api.Deployment{Namespace: "shared", JobID: "web"}}}, "shared", "east", east)
	check(api.Event{Topic: api.TopicEvaluation, Payload: map[string]any{"Evaluation": &api.Evaluation{Namespace: "isolated", JobID: "web"}}}, "*", "west", westIsolated)

	childID := "web/periodic-test"
	child := &api.Job{ID: &childID, ParentID: new("web"), Namespace: new("shared"), Meta: job.Meta}
	check(api.Event{Topic: api.TopicJob, Payload: map[string]any{"Job": child}}, "shared", "west", west)
	check(api.Event{Topic: api.TopicAllocation, Payload: map[string]any{"Allocation": &api.Allocation{Namespace: "shared", JobID: childID, Job: child}}}, "shared", "west", west)
	check(api.Event{Topic: api.TopicEvaluation, Payload: map[string]any{"Evaluation": &api.Evaluation{Namespace: "shared", JobID: childID}}}, "shared", "west")

	rec.replaceEventOwners(west, "west", nil)
	check(jobEvent, "shared", "west")
	check(jobEvent, "shared", "east", east)
}

func TestRegionlessJobEventsKeepLegacyMetadataFallback(t *testing.T) {
	job := &api.Job{ID: new("web"), Namespace: new("shared"), Meta: map[string]string{MetaApp: "app"}}
	event := api.Event{Topic: api.TopicJob, Payload: map[string]any{"Job": job}}
	rec := NewApplicationReconciler(nil, nil, NomadBackend{}, nil, nil)
	mapper := rec.NomadEventMapper()
	want := operator.Key{Kind: KindApplication, Namespace: operator.DefaultNamespace, Name: "app"}
	if got := mapper(event, "shared", ""); !slices.Equal(got, []operator.Key{want}) {
		t.Fatalf("legacy mapper got %v, want %v", got, want)
	}
	if got := mapper(event, "shared", "east"); len(got) != 0 {
		t.Fatalf("regional mapper trusted ownership metadata: %v", got)
	}
	ref := store.ResourceRef{Kind: store.ResourceKindJob, Namespace: "shared", Name: "web"}
	rec.replaceEventOwners(want, "east", []store.ResourceRef{ref})
	alloc := api.Event{Topic: api.TopicAllocation, Payload: map[string]any{"Allocation": &api.Allocation{Namespace: "shared", JobID: "web"}}}
	if got := mapper(alloc, "shared", ""); !slices.Equal(got, []operator.Key{want}) {
		t.Fatalf("legacy allocation mapped to %v, want %v", got, want)
	}
	rec.replaceEventOwners(operator.Key{Kind: KindApplication, Namespace: "default", Name: "other"}, "west", []store.ResourceRef{ref})
	if got := mapper(event, "shared", ""); len(got) != 0 {
		t.Fatalf("legacy job metadata bypassed ambiguous ownership: %v", got)
	}
	if got := mapper(alloc, "shared", ""); len(got) != 0 {
		t.Fatalf("legacy allocation guessed at ambiguous ownership: %v", got)
	}
}
