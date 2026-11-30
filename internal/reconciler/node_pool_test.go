package reconciler_test

import (
	"context"
	"reflect"
	"testing"

	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/reconciler"
	"github.com/rpcpool/triton/internal/spec"
	"github.com/rpcpool/triton/internal/store"
)

func TestJobNodePoolsInStatus(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	writeManifest(t, dir, "explicit.nomad.hcl", `
job "explicit" {
  datacenters = ["dc"]
  node_pool = "dedicated"
}`)
	writeManifest(t, dir, "inherited.nomad.hcl", `job "inherited" { datacenters = ["dc"] }`)
	writeManifest(t, dir, "default.nomad.hcl", `job "default" { datacenters = ["dc"] }`)

	app := spec.Application{
		Name: "pools", Source: spec.Source{RepoURL: "local"},
		SyncPolicy: spec.SyncPolicy{Automated: true, Adopt: true},
	}
	sim := newFakeNomad()
	sim.jobs["default/explicit"] = &api.Job{ID: new("explicit"), NodePool: new("old")}
	sim.jobs["default/inherited"] = &api.Job{ID: new("inherited"), NodePool: new("shared")}
	state := store.NewMemoryStore()
	rec := reconciler.NewApplicationReconciler(
		reconciler.NewStaticAppProvider(app), staticCheckout{dir, testRevision}, sim.backend(), state, nil,
	)
	if _, err := rec.Reconcile(ctx, applicationRequest(app)); err != nil {
		t.Fatal(err)
	}
	status, err := state.GetStatus(ctx, "default", app.Name)
	if err != nil || status == nil {
		t.Fatalf("get status: (%+v, %v)", status, err)
	}
	pools := make(map[string]string)
	for _, resource := range status.ManagedResources {
		pools[resource.Name] = resource.NodePool
	}
	want := map[string]string{"explicit": "dedicated", "inherited": "shared", "default": api.NodePoolDefault}
	if !reflect.DeepEqual(pools, want) {
		t.Fatalf("job status node pools = %v, want %v", pools, want)
	}
}
