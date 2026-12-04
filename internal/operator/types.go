// Package operator provides a Kubernetes controller-runtime style operator
// framework tailored for HashiCorp Nomad. It has zero dependencies on any
// application-specific continuous delivery logic so it can be extracted as a
// standalone nomad-operator library.
package operator

import (
	"context"
	"fmt"
	"time"
)

// DefaultNamespace is used when a resource does not belong to a specific
// Nomad namespace (or defaults to "default").
const DefaultNamespace = "default"

// Key uniquely identifies a reconcilable object, analogous to
// k8s.io/apimachinery/pkg/types.NamespacedName with an optional Kind.
type Key struct {
	Kind      string `json:"kind,omitempty"`
	Region    string `json:"region,omitempty"`
	Namespace string `json:"namespace,omitempty"`
	Name      string `json:"name"`
}

// String returns a human-readable representation of Key.
func (k Key) String() string {
	ns := k.Namespace
	if ns == "" {
		ns = DefaultNamespace
	}
	if k.Region != "" {
		ns = k.Region + "/" + ns
	}
	if k.Kind != "" {
		return fmt.Sprintf("%s/%s/%s", k.Kind, ns, k.Name)
	}
	return fmt.Sprintf("%s/%s", ns, k.Name)
}

// Request contains the information necessary to reconcile an object.
type Request struct {
	Key Key
}

// String returns the string representation of the underlying Key.
func (r Request) String() string {
	return r.Key.String()
}

// Result contains the outcome of a Reconciler invocation.
type Result struct {
	// Requeue tells the Controller to requeue the reconcile key. Defaults to
	// false. If RequeueAfter is greater than 0, Requeue is implied.
	Requeue bool

	// RequeueAfter if greater than 0, tells the Controller to wait the given
	// duration before requeuing the Request.
	RequeueAfter time.Duration
}

// IsZero returns true if no requeue is requested.
func (r Result) IsZero() bool {
	return !r.Requeue && r.RequeueAfter <= 0
}

// Reconciler is the core interface implemented by controller business logic.
type Reconciler interface {
	Reconcile(ctx context.Context, req Request) (Result, error)
}

// ReconcileFunc is an adapter to allow the use of ordinary functions as Reconcilers.
type ReconcileFunc func(ctx context.Context, req Request) (Result, error)

// Reconcile implements Reconciler.
func (f ReconcileFunc) Reconcile(ctx context.Context, req Request) (Result, error) {
	return f(ctx, req)
}

// Predicate filters events before they are enqueued to a Controller's WorkQueue.
type Predicate func(req Request) bool
