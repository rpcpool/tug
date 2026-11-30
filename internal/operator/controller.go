package operator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// Controller binds a Reconciler to one or more event Sources, an optional
// Predicate filter, and a pool of worker goroutines draining a WorkQueue.
type Controller struct {
	name        string
	kind        string
	reconciler  Reconciler
	sources     []Source
	predicates  []Predicate
	queue       WorkQueue
	concurrency int
	logger      *slog.Logger
}

// ControllerConfig holds parameters to construct a Controller directly.
type ControllerConfig struct {
	Name        string
	Kind        string
	Reconciler  Reconciler
	Sources     []Source
	Predicates  []Predicate
	Queue       WorkQueue
	Concurrency int
	Logger      *slog.Logger
}

// NewController creates a new Controller from ControllerConfig.
func NewController(cfg ControllerConfig) (*Controller, error) {
	if cfg.Name == "" {
		return nil, errors.New("controller name is required")
	}
	if cfg.Reconciler == nil {
		return nil, fmt.Errorf("controller %q requires a non-nil Reconciler", cfg.Name)
	}
	concurrency := cfg.Concurrency
	if concurrency <= 0 {
		concurrency = 1
	}
	q := cfg.Queue
	if q == nil {
		q = NewWorkQueue(nil)
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Controller{
		name:        cfg.Name,
		kind:        cfg.Kind,
		reconciler:  cfg.Reconciler,
		sources:     cfg.Sources,
		predicates:  cfg.Predicates,
		queue:       q,
		concurrency: concurrency,
		logger:      logger.With("controller", cfg.Name),
	}, nil
}

// Name returns the controller's registered name.
func (c *Controller) Name() string {
	return c.name
}

// Queue returns the controller's underlying WorkQueue.
func (c *Controller) Queue() WorkQueue {
	return c.queue
}

// Enqueue adds a Key to the controller's queue if it passes all predicates.
func (c *Controller) Enqueue(key Key) {
	if c.kind != "" && key.Kind == "" {
		key.Kind = c.kind
	}
	req := Request{Key: key}
	for _, p := range c.predicates {
		if p != nil && !p(req) {
			return
		}
	}
	c.queue.Add(key)
}

// filteredQueue wraps WorkQueue so Sources automatically pass through controller predicates.
type filteredQueue struct {
	WorkQueue
	ctrl *Controller
}

func (fq *filteredQueue) Add(item Key) {
	fq.ctrl.Enqueue(item)
}

func (fq *filteredQueue) AddAfter(item Key, duration time.Duration) {
	if fq.ctrl.kind != "" && item.Kind == "" {
		item.Kind = fq.ctrl.kind
	}
	req := Request{Key: item}
	for _, p := range fq.ctrl.predicates {
		if p != nil && !p(req) {
			return
		}
	}
	fq.WorkQueue.AddAfter(item, duration)
}

// Start launches all configured Sources and worker goroutines, blocking until
// ctx is cancelled and all workers have finished in-flight reconciliations.
func (c *Controller) Start(ctx context.Context) error {
	c.logger.Info("starting controller", "concurrency", c.concurrency, "sources", len(c.sources))

	var wg sync.WaitGroup
	fq := &filteredQueue{WorkQueue: c.queue, ctrl: c}

	// Start sources
	for _, src := range c.sources {
		src := src
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := src.Start(ctx, fq); err != nil && ctx.Err() == nil {
				c.logger.Error("source exited with error", "error", err)
			}
		}()
	}

	// Shut down queue when context is cancelled
	go func() {
		<-ctx.Done()
		c.queue.ShutDown()
	}()

	// Start workers
	var workerWG sync.WaitGroup
	for i := 0; i < c.concurrency; i++ {
		workerID := i
		workerWG.Add(1)
		go func() {
			defer workerWG.Done()
			c.runWorker(ctx, workerID)
		}()
	}

	workerWG.Wait()
	wg.Wait()
	c.logger.Info("controller stopped")
	return nil
}

func (c *Controller) runWorker(ctx context.Context, workerID int) {
	for c.processNextWorkItem(ctx, workerID) {
	}
}

func (c *Controller) processNextWorkItem(ctx context.Context, _ int) bool {
	key, shutdown := c.queue.Get()
	if shutdown {
		return false
	}
	defer c.queue.Done(key)

	if c.kind != "" && key.Kind == "" {
		key.Kind = c.kind
	}
	req := Request{Key: key}
	res, err := c.reconciler.Reconcile(ctx, req)
	if err != nil {
		c.logger.Warn("reconcile failed; requeuing with rate limit",
			"key", key.String(),
			"requeues", c.queue.NumRequeues(key),
			"error", err,
		)
		c.queue.AddRateLimited(key)
		return true
	}

	c.queue.Forget(key)
	if res.RequeueAfter > 0 {
		c.queue.AddAfter(key, res.RequeueAfter)
	} else if res.Requeue {
		c.queue.Add(key)
	}
	return true
}

// ControllerBuilder provides a fluent builder API modeled after
// sigs.k8s.io/controller-runtime/pkg/builder.
type ControllerBuilder struct {
	mgr         *Manager
	name        string
	kind        string
	sources     []Source
	predicates  []Predicate
	queue       WorkQueue
	concurrency int
}

// NewControllerBuilder initializes a new ControllerBuilder attached to mgr.
func NewControllerBuilder(mgr *Manager) *ControllerBuilder {
	return &ControllerBuilder{
		mgr:         mgr,
		concurrency: 1,
	}
}

// Named sets the name of the controller being built.
func (b *ControllerBuilder) Named(name string) *ControllerBuilder {
	b.name = name
	return b
}

// For sets the primary resource kind managed by this controller.
func (b *ControllerBuilder) For(kind string) *ControllerBuilder {
	b.kind = kind
	if b.name == "" {
		b.name = kind
	}
	return b
}

// Watches registers an event Source with the controller.
func (b *ControllerBuilder) Watches(src Source) *ControllerBuilder {
	if src != nil {
		b.sources = append(b.sources, src)
	}
	return b
}

// WithEventFilter attaches a Predicate that filters incoming Requests.
func (b *ControllerBuilder) WithEventFilter(p Predicate) *ControllerBuilder {
	if p != nil {
		b.predicates = append(b.predicates, p)
	}
	return b
}

// WithConcurrency sets the number of concurrent reconcile workers.
func (b *ControllerBuilder) WithConcurrency(n int) *ControllerBuilder {
	b.concurrency = n
	return b
}

// WithWorkQueue overrides the default WorkQueue for the controller.
func (b *ControllerBuilder) WithWorkQueue(q WorkQueue) *ControllerBuilder {
	b.queue = q
	return b
}

// Build constructs the Controller and registers it with the Manager (if non-nil).
func (b *ControllerBuilder) Build(r Reconciler) (*Controller, error) {
	var logger *slog.Logger
	if b.mgr != nil {
		logger = b.mgr.Logger()
	}
	ctrl, err := NewController(ControllerConfig{
		Name:        b.name,
		Kind:        b.kind,
		Reconciler:  r,
		Sources:     b.sources,
		Predicates:  b.predicates,
		Queue:       b.queue,
		Concurrency: b.concurrency,
		Logger:      logger,
	})
	if err != nil {
		return nil, err
	}
	if b.mgr != nil {
		if err := b.mgr.AddController(ctrl); err != nil {
			return nil, err
		}
	}
	return ctrl, nil
}

// Complete builds and registers the Controller with the Manager.
func (b *ControllerBuilder) Complete(r Reconciler) error {
	_, err := b.Build(r)
	return err
}
