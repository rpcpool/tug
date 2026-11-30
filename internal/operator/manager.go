package operator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"

	"github.com/hashicorp/nomad/api"
)

// HealthChecker is a probe function returning nil when healthy/ready.
type HealthChecker func(req *http.Request) error

// LeaderElector allows plugging in leader election (e.g., via Nomad locks or Consul sessions)
// before starting controllers.
type LeaderElector interface {
	Run(ctx context.Context, onStartedLeading func(ctx context.Context) error) error
}

// Manager coordinates shared dependencies (such as the Nomad API client and logger),
// lifecycle of registered controllers, health/readiness checks, and optional leader election.
type Manager struct {
	client        *api.Client
	logger        *slog.Logger
	leaderElector LeaderElector

	mu          sync.RWMutex
	controllers map[string]*Controller
	order       []*Controller
	healthz     map[string]HealthChecker
	readyz      map[string]HealthChecker
	started     atomic.Bool
}

// ManagerOptions configures a new Manager instance.
type ManagerOptions struct {
	NomadClient   *api.Client
	NomadConfig   *api.Config
	Logger        *slog.Logger
	LeaderElector LeaderElector
}

// NewManager creates a new operator Manager.
func NewManager(opts ManagerOptions) (*Manager, error) {
	client := opts.NomadClient
	if client == nil {
		cfg := opts.NomadConfig
		if cfg == nil {
			cfg = api.DefaultConfig()
		}
		var err error
		client, err = api.NewClient(cfg)
		if err != nil {
			return nil, fmt.Errorf("create nomad client: %w", err)
		}
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Manager{
		client:        client,
		logger:        logger,
		leaderElector: opts.LeaderElector,
		controllers:   make(map[string]*Controller),
		healthz:       make(map[string]HealthChecker),
		readyz:        make(map[string]HealthChecker),
	}, nil
}

// Client returns the shared Nomad *api.Client.
func (m *Manager) Client() *api.Client {
	return m.client
}

// Logger returns the manager's structured logger.
func (m *Manager) Logger() *slog.Logger {
	return m.logger
}

// AddController registers a Controller with the Manager.
func (m *Manager) AddController(ctrl *Controller) error {
	if ctrl == nil {
		return errors.New("cannot add nil controller")
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.controllers[ctrl.Name()]; exists {
		return fmt.Errorf("controller %q already registered", ctrl.Name())
	}
	m.controllers[ctrl.Name()] = ctrl
	m.order = append(m.order, ctrl)
	return nil
}

// Controller returns a registered controller by name, or nil if not found.
func (m *Manager) Controller(name string) *Controller {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.controllers[name]
}

// Controllers returns all registered controllers in registration order.
func (m *Manager) Controllers() []*Controller {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*Controller, len(m.order))
	copy(out, m.order)
	return out
}

// AddHealthzCheck registers a liveness check hook.
func (m *Manager) AddHealthzCheck(name string, check HealthChecker) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.healthz[name] = check
}

// AddReadyzCheck registers a readiness check hook.
func (m *Manager) AddReadyzCheck(name string, check HealthChecker) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.readyz[name] = check
}

// HealthzHandler returns an http.HandlerFunc that evaluates all registered liveness checks.
func (m *Manager) HealthzHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		m.mu.RLock()
		checks := make(map[string]HealthChecker, len(m.healthz))
		for k, v := range m.healthz {
			checks[k] = v
		}
		m.mu.RUnlock()

		for name, check := range checks {
			if check != nil {
				if err := check(r); err != nil {
					http.Error(w, fmt.Sprintf("healthz check %q failed: %v", name, err), http.StatusServiceUnavailable)
					return
				}
			}
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	}
}

// ReadyzHandler returns an http.HandlerFunc that evaluates manager startup state and readiness checks.
func (m *Manager) ReadyzHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !m.started.Load() {
			http.Error(w, "manager not started", http.StatusServiceUnavailable)
			return
		}
		m.mu.RLock()
		checks := make(map[string]HealthChecker, len(m.readyz))
		for k, v := range m.readyz {
			checks[k] = v
		}
		m.mu.RUnlock()

		for name, check := range checks {
			if check != nil {
				if err := check(r); err != nil {
					http.Error(w, fmt.Sprintf("readyz check %q failed: %v", name, err), http.StatusServiceUnavailable)
					return
				}
			}
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	}
}

// Start runs all registered controllers (optionally gated by leader election)
// and blocks until ctx is cancelled and all controllers have cleanly stopped.
func (m *Manager) Start(ctx context.Context) error {
	runControllers := func(leadCtx context.Context) error {
		m.started.Store(true)
		defer m.started.Store(false)

		ctrls := m.Controllers()
		m.logger.Info("starting operator manager", "controllers", len(ctrls))

		var wg sync.WaitGroup
		errCh := make(chan error, len(ctrls))

		for _, ctrl := range ctrls {
			ctrl := ctrl
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := ctrl.Start(leadCtx); err != nil {
					errCh <- fmt.Errorf("controller %s: %w", ctrl.Name(), err)
				}
			}()
		}

		wg.Wait()
		close(errCh)

		var errs []error
		for err := range errCh {
			errs = append(errs, err)
		}
		m.logger.Info("operator manager stopped")
		return errors.Join(errs...)
	}

	if m.leaderElector != nil {
		return m.leaderElector.Run(ctx, runControllers)
	}
	return runControllers(ctx)
}
