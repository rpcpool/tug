package operator_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/operator"
)

func TestWorkQueueDeduplicationAndInFlight(t *testing.T) {
	limiter := operator.NewExponentialFailureRateLimiter(5*time.Millisecond, 50*time.Millisecond)
	q := operator.NewWorkQueue(limiter)
	defer q.ShutDown()

	k1 := operator.Key{Kind: "Job", Namespace: "default", Name: "web"}
	k2 := operator.Key{Kind: "Job", Namespace: "default", Name: "db"}

	// Duplicate adds before Get should collapse into 1 item.
	q.Add(k1)
	q.Add(k1)
	q.Add(k2)
	if got := q.Len(); got != 2 {
		t.Fatalf("expected queue len 2, got %d", got)
	}

	item, shutdown := q.Get()
	if shutdown || item != k1 {
		t.Fatalf("expected %v, got %v (shutdown=%v)", k1, item, shutdown)
	}

	// Re-adding k1 while it is in-flight (before Done) should not immediately push to queue,
	// but mark it dirty so Done(k1) re-queues it.
	q.Add(k1)
	if got := q.Len(); got != 1 { // only k2 is waiting in queue
		t.Fatalf("expected queue len 1 while k1 is in-flight, got %d", got)
	}

	q.Done(k1)
	if got := q.Len(); got != 2 { // k2 and re-queued k1
		t.Fatalf("expected queue len 2 after Done(k1), got %d", got)
	}
}

func TestWorkQueueRateLimitAndForget(t *testing.T) {
	limiter := operator.NewExponentialFailureRateLimiter(10*time.Millisecond, 100*time.Millisecond)
	q := operator.NewWorkQueue(limiter)
	defer q.ShutDown()

	k := operator.Key{Namespace: "default", Name: "app"}

	d1 := limiter.When(k)
	d2 := limiter.When(k)
	if d2 <= d1 {
		t.Fatalf("expected exponential backoff d2 (%v) > d1 (%v)", d2, d1)
	}
	if got := q.NumRequeues(k); got != 2 {
		t.Fatalf("expected 2 requeues, got %d", got)
	}

	q.Forget(k)
	if got := q.NumRequeues(k); got != 0 {
		t.Fatalf("expected 0 requeues after Forget, got %d", got)
	}

	q.AddRateLimited(k)
	item, shutdown := q.Get()
	if shutdown || item != k {
		t.Fatalf("expected rate-limited item %v, got %v", k, item)
	}
	q.Done(item)
}

type fakeEventStream struct {
	mu      sync.Mutex
	calls   int
	indices []uint64
	batches [][]*api.Events
	errOn   map[int]error
}

func (f *fakeEventStream) Stream(ctx context.Context, _ map[api.Topic][]string, index uint64, _ *api.QueryOptions) (<-chan *api.Events, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	callIdx := f.calls
	f.calls++
	f.indices = append(f.indices, index)

	if err, exists := f.errOn[callIdx]; exists {
		return nil, err
	}

	ch := make(chan *api.Events, 8)
	var batch []*api.Events
	if callIdx < len(f.batches) {
		batch = f.batches[callIdx]
	}

	go func() {
		defer close(ch)
		for _, evs := range batch {
			select {
			case <-ctx.Done():
				return
			case ch <- evs:
			}
		}
	}()

	return ch, nil
}

func TestNomadEventSourceWatermarksAndReconnect(t *testing.T) {
	jobID1 := "ingress"
	ns1 := "prod"
	jobID2 := "payments"

	fakeStream := &fakeEventStream{
		errOn: map[int]error{
			0: errors.New("temporary connection refused"),
		},
		batches: [][]*api.Events{
			nil, // call 0 errors
			{ // call 1 succeeds and emits index 42, then closes
				{
					Index: 42,
					Events: []api.Event{
						{
							Topic: api.TopicJob,
							Index: 42,
							Payload: map[string]interface{}{
								"Job": &api.Job{
									ID:        &jobID1,
									Namespace: &ns1,
								},
							},
						},
					},
				},
			},
			{ // call 2 reconnects starting from index 42 and emits index 50
				{
					Index: 50,
					Events: []api.Event{
						{
							Topic: api.TopicJob,
							Index: 50,
							Key:   jobID2,
						},
					},
				},
			},
		},
	}

	src := &operator.NomadEventSource{
		Provider:    fakeStream,
		BaseBackoff: 5 * time.Millisecond,
		MaxBackoff:  20 * time.Millisecond,
	}

	q := operator.NewWorkQueue(nil)
	defer q.ShutDown()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		_ = src.Start(ctx, q)
	}()

	got1, shutdown := q.Get()
	if shutdown {
		t.Fatal("unexpected shutdown waiting for first event")
	}
	q.Done(got1)
	if got1.Name != jobID1 || got1.Namespace != ns1 {
		t.Fatalf("unexpected first key: %+v", got1)
	}

	got2, shutdown := q.Get()
	if shutdown {
		t.Fatal("unexpected shutdown waiting for second event")
	}
	q.Done(got2)
	if got2.Name != jobID2 {
		t.Fatalf("unexpected second key: %+v", got2)
	}

	cancel()

	if got := src.LastIndex(); got != 50 {
		t.Fatalf("expected high-watermark index 50, got %d", got)
	}

	fakeStream.mu.Lock()
	defer fakeStream.mu.Unlock()
	if len(fakeStream.indices) < 3 {
		t.Fatalf("expected at least 3 stream attempts, got %d", len(fakeStream.indices))
	}
	if fakeStream.indices[2] != 42 {
		t.Fatalf("expected 3rd stream attempt to resume from index 42, got %d", fakeStream.indices[2])
	}
}

func TestControllerBuilderAndManagerLifecycle(t *testing.T) {
	mgr, err := operator.NewManager(operator.ManagerOptions{})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	ch := make(chan operator.Key, 10)
	var attempts atomic.Int32
	reconciled := make(chan operator.Key, 10)

	err = operator.NewControllerBuilder(mgr).
		Named("app-controller").
		For("Application").
		Watches(operator.NewChannelSource(ch)).
		WithEventFilter(func(req operator.Request) bool {
			return req.Key.Name != "ignored"
		}).
		WithConcurrency(2).
		Complete(operator.ReconcileFunc(func(_ context.Context, req operator.Request) (operator.Result, error) {
			count := attempts.Add(1)
			if count == 1 {
				// Fail once to test automatic rate-limited retry
				return operator.Result{}, errors.New("transient error")
			}
			reconciled <- req.Key
			return operator.Result{}, nil
		}))
	if err != nil {
		t.Fatalf("ControllerBuilder.Complete: %v", err)
	}

	// Verify healthz / readyz before and during Manager run
	mgr.AddHealthzCheck("ping", func(_ *http.Request) error { return nil })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	doneCh := make(chan error, 1)
	go func() {
		doneCh <- mgr.Start(ctx)
	}()

	ch <- operator.Key{Namespace: "default", Name: "ignored"}
	ch <- operator.Key{Namespace: "default", Name: "my-app"}

	select {
	case got := <-reconciled:
		if got.Name != "my-app" || got.Kind != "Application" {
			t.Fatalf("unexpected reconciled key: %+v", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for reconciliation")
	}

	if attempts.Load() < 2 {
		t.Fatalf("expected at least 2 attempts (1 failure + 1 retry), got %d", attempts.Load())
	}

	// Check readyz endpoint while running
	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec := httptest.NewRecorder()
	mgr.ReadyzHandler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected readyz 200 OK, got %d: %s", rec.Code, rec.Body.String())
	}

	cancel()
	select {
	case err := <-doneCh:
		if err != nil {
			t.Fatalf("mgr.Start returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for manager shutdown")
	}
}
