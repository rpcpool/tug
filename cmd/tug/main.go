// Command tug is a continuous delivery controller and CLI for HashiCorp Nomad,
// built using the Kubernetes operator pattern.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"runtime"
	"runtime/metrics"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/git"
	"github.com/rpcpool/triton/internal/githubapp"
	"github.com/rpcpool/triton/internal/jobpins"
	"github.com/rpcpool/triton/internal/jobpolicy"
	"github.com/rpcpool/triton/internal/operator"
	"github.com/rpcpool/triton/internal/reconciler"
	"github.com/rpcpool/triton/internal/spec"
	"github.com/rpcpool/triton/internal/store"
	"github.com/rpcpool/triton/internal/webhook"
	"github.com/rpcpool/triton/internal/webui"
)

// Ko sets defaultCommand for the controller image.
var defaultCommand string

func main() {
	args := os.Args[1:]
	if len(args) == 0 && defaultCommand != "" {
		args = []string{defaultCommand}
	}
	if err := run(args, os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		printUsage(stderr)
		return errors.New("subcommand required (controller, diff, status)")
	}

	switch args[0] {
	case "controller", "run":
		return runController(args[1:], stdout, stderr)
	case "diff", "plan":
		return runDiff(args[1:], stdout, stderr)
	case "status":
		return runStatus(args[1:], stdout, stderr)
	case "help", "-h", "--help":
		printUsage(stdout)
		return nil
	default:
		printUsage(stderr)
		return fmt.Errorf("unknown subcommand %q", args[0])
	}
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, `tug - Continuous Delivery Operator for HashiCorp Nomad

Usage:
  tug <subcommand> [flags]

Subcommands:
  controller (run)   Run the tug operator manager daemon
  diff (plan)        Compute local diff/plan for an Application against Nomad
  status             List Applications and their sync/health status`)
}

// GitAppProvider loads Application specs from a bootstrap Git repository (App-of-Apps pattern).
type GitAppProvider struct {
	Fetcher          git.Fetcher
	Source           spec.Source
	GeneratorFetcher spec.GeneratorFetcher
}

func (g *GitAppProvider) readSpecs(ctx context.Context) (*spec.ApplicationSpecs, error) {
	res, err := g.Fetcher.Fetch(ctx, g.Source)
	if err != nil {
		return nil, err
	}
	defer res.Release()
	return spec.ReadApplications(res.ManifestDir)
}

func (g *GitAppProvider) ListApplications(ctx context.Context) ([]spec.Application, error) {
	specs, err := g.readSpecs(ctx)
	if err != nil {
		return nil, err
	}
	return specs.Expand(ctx, g.GeneratorFetcher)
}

func (g *GitAppProvider) ListApplicationSets(ctx context.Context) ([]string, error) {
	specs, err := g.readSpecs(ctx)
	if err != nil {
		return nil, err
	}
	return specs.ApplicationSetNames(), nil
}

func generatorFetcher(fetcher git.Fetcher, policy spec.ProjectPolicy) spec.GeneratorFetcher {
	return func(ctx context.Context, project string, source spec.Source) (string, func(), error) {
		if err := policy.ValidateGeneratorSource(project, source.RepoURL); err != nil {
			return "", nil, err
		}
		checkout, err := fetcher.Fetch(ctx, source)
		if err != nil {
			return "", nil, err
		}
		return checkout.ManifestDir, checkout.Release, nil
	}
}

func (g *GitAppProvider) GetApplication(ctx context.Context, namespace, name string) (*spec.Application, error) {
	if namespace == "" {
		namespace = "default"
	}
	apps, err := g.ListApplications(ctx)
	if err != nil {
		return nil, err
	}
	for i := range apps {
		if apps[i].Namespace == namespace && apps[i].Name == name {
			return &apps[i], nil
		}
	}
	return nil, nil
}

func parseNomadEventNamespaces(single, list string) ([]string, error) {
	single = strings.TrimSpace(single)
	if single != "" && list != "" {
		return nil, errors.New("set one of --nomad-event-namespace and --nomad-event-namespaces")
	}
	if list == "" {
		if single == "" {
			return []string{"*"}, nil
		}
		if strings.Contains(single, ",") {
			return nil, errors.New("use --nomad-event-namespaces for a list")
		}
		list = single
	}

	var namespaces []string
	seen := make(map[string]bool)
	for _, value := range strings.Split(list, ",") {
		namespace := strings.TrimSpace(value)
		if namespace == "" {
			return nil, errors.New("Nomad event namespaces cannot contain an empty entry")
		}
		if !seen[namespace] {
			namespaces = append(namespaces, namespace)
			seen[namespace] = true
		}
	}
	if seen["*"] && len(namespaces) != 1 {
		return nil, errors.New("the Nomad event namespace wildcard must be used alone")
	}
	return namespaces, nil
}

func runController(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("tug controller", flag.ContinueOnError)
	fs.SetOutput(stderr)
	anonymousReadDefault := false
	if value := os.Getenv("TUG_ANONYMOUS_READ"); value != "" {
		parsed, err := strconv.ParseBool(value)
		if err != nil {
			return fmt.Errorf("parse TUG_ANONYMOUS_READ: %w", err)
		}
		anonymousReadDefault = parsed
	}

	appsDir := fs.String("apps-dir", envOr("TUG_APPS_DIR", ""), "Directory or file containing Application specs")
	projectsFile := fs.String("projects-file", envOr("TUG_PROJECTS_FILE", ""), "Trusted project policy file")
	anonymousRead := fs.Bool("anonymous-read", anonymousReadDefault, "Allow anonymous read access to public_read projects (requires OIDC and --projects-file)")
	bootstrapRepo := fs.String("bootstrap-repo", envOr("TUG_BOOTSTRAP_REPO", ""), "App-of-Apps Git repository URL containing Application specs")
	bootstrapPath := fs.String("bootstrap-path", envOr("TUG_BOOTSTRAP_PATH", "."), "Subdirectory in bootstrap-repo containing Application specs")
	bootstrapRev := fs.String("bootstrap-revision", envOr("TUG_BOOTSTRAP_REVISION", "HEAD"), "Target revision for bootstrap-repo")
	cacheDir := fs.String("cache-dir", envOr("TUG_CACHE_DIR", ""), "Local directory for Git worktree cache")
	githubAppFile := fs.String("github-app-credentials-file", os.Getenv("TUG_GITHUB_APP_CREDENTIALS_FILE"), "Trusted GitHub App credentials JSON file for private GitHub repositories")
	stateBackend := fs.String("state-backend", envOr("TUG_STATE_BACKEND", "memory"), "State store backend: consul | nomad-var | memory")
	auditBackend := fs.String("audit-backend", envOr("TUG_AUDIT_BACKEND", ""), "Audit event backend (defaults to --state-backend): consul | nomad-var | memory")
	consulAddr := fs.String("consul-addr", envOr("CONSUL_HTTP_ADDR", "http://127.0.0.1:8500"), "Consul HTTP address (for --state-backend=consul)")
	consulPrefix := fs.String("consul-prefix", envOr("TUG_CONSUL_PREFIX", "tug/status"), "Consul KV prefix for status storage")
	consulAuditPrefix := fs.String("consul-audit-prefix", envOr("TUG_CONSUL_AUDIT_PREFIX", "tug/audit"), "Consul KV prefix for append-only audit events")
	nomadAddr := fs.String("nomad-addr", envOr("NOMAD_ADDR", "http://127.0.0.1:4646"), "Nomad HTTP API address")
	jobRegions := fs.String("nomad-job-regions", os.Getenv("TUG_NOMAD_JOB_REGIONS"), "JSON addresses and token file paths for regional Nomad jobs and events")
	nomadVarNS := fs.String("nomad-var-namespace", envOr("TUG_NOMAD_VAR_NAMESPACE", "default"), "Nomad namespace for nomad-var status pointers")
	nomadVarPrefix := fs.String("nomad-var-prefix", envOr("TUG_NOMAD_VAR_PREFIX", "tug/status"), "Nomad variable path prefix for status pointers")
	nomadAuditPrefix := fs.String("nomad-audit-prefix", envOr("TUG_NOMAD_AUDIT_PREFIX", "tug/audit"), "Nomad variable path prefix for append-only audit events")
	nomadEventNamespace := fs.String("nomad-event-namespace", os.Getenv("TUG_NOMAD_EVENT_NAMESPACE"), "Single namespace to watch for Nomad events")
	nomadEventNamespaces := fs.String("nomad-event-namespaces", os.Getenv("TUG_NOMAD_EVENT_NAMESPACES"), "Comma-separated event namespaces (default: all namespaces)")
	workers := fs.Int("workers", 2, "Number of concurrent reconciliation workers")
	resyncInterval := fs.Duration("resync-interval", 1*time.Minute, "Periodic full resync interval")
	listenAddr := fs.String("listen-addr", envOr("TUG_LISTEN_ADDR", ":8080"), "HTTP listen address for /healthz, /readyz, /api/v1/applications, and /api/v1/webhooks/git")
	pprofAddr := fs.String("pprof-addr", envOr("TUG_PPROF_ADDR", ""), "Optional pprof listener address, for example 127.0.0.1:6060")
	webhookSecret := fs.String("webhook-secret", envOr("TUG_WEBHOOK_SECRET", ""), "Optional shared secret for verifying Git push webhook signatures/tokens")
	admissionFile := fs.String("admission-file", os.Getenv("TUG_ADMISSION_FILE"), "Trusted Nomad admission rules JSON file")
	artifactPins := fs.String("artifact-pins", os.Getenv("TUG_ARTIFACT_PINS"), "JSON list of release artifact pins")
	opaDecisionURL := fs.String("opa-decision-url", os.Getenv("TUG_OPA_DECISION_URL"), "Optional OPA Data API URL for Nomad job decisions")

	if err := fs.Parse(args); err != nil {
		return err
	}
	admissionConfig, err := loadAdmissionFile(*admissionFile)
	if err != nil {
		return err
	}
	pins, err := jobpins.Parse(*artifactPins)
	if err != nil {
		return fmt.Errorf("--artifact-pins: %w", err)
	}
	var jobPolicy reconciler.JobPolicy
	if *opaDecisionURL != "" {
		opa, err := jobpolicy.NewOPA(*opaDecisionURL)
		if err != nil {
			return err
		}
		jobPolicy = opa
	}
	eventNamespaces, err := parseNomadEventNamespaces(*nomadEventNamespace, *nomadEventNamespaces)
	if err != nil {
		return err
	}
	if *auditBackend == "" {
		*auditBackend = *stateBackend
	}
	if *anonymousRead && *listenAddr == "" {
		return errors.New("--anonymous-read requires the HTTP listener")
	}
	if *appsDir == "" && *bootstrapRepo == "" {
		return errors.New("either --apps-dir or --bootstrap-repo is required")
	}

	logger := slog.New(slog.NewTextHandler(stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	nomadCfg := api.DefaultConfig()
	if *nomadAddr != "" {
		nomadCfg.Address = *nomadAddr
	}
	mgr, err := operator.NewManager(operator.ManagerOptions{
		NomadConfig: nomadCfg,
		Logger:      logger,
	})
	if err != nil {
		return err
	}

	stStore, err := buildStatusStore(*stateBackend, mgr.Client(), *consulAddr, *consulPrefix, *nomadVarNS, *nomadVarPrefix)
	if err != nil {
		return err
	}
	stStore = store.NewObservableStatusStore(stStore)
	auditStore, err := buildAuditStore(*auditBackend, mgr.Client(), *consulAddr, *consulAuditPrefix, *nomadVarNS, *nomadAuditPrefix)
	if err != nil {
		return err
	}

	fetcher, err := newGitFetcher(*cacheDir, *githubAppFile)
	if err != nil {
		return err
	}

	projects, err := spec.LoadProjects(*projectsFile)
	if err != nil {
		return err
	}
	generator := generatorFetcher(fetcher, projects)
	var appProvider reconciler.ApplicationProvider
	if *bootstrapRepo != "" {
		appProvider = &GitAppProvider{
			Fetcher:          fetcher,
			GeneratorFetcher: generator,
			Source: spec.Source{
				RepoURL:        *bootstrapRepo,
				Path:           *bootstrapPath,
				TargetRevision: *bootstrapRev,
			},
		}
	} else {
		appProvider = &reconciler.DirectoryAppProvider{Dir: *appsDir, GeneratorFetcher: generator}
	}

	regionalClients, err := newRegionalNomadClients(nomadCfg.Region, *jobRegions)
	if err != nil {
		return err
	}
	backend := newJobBackend(mgr.Client(), nomadCfg.Region, regionalClients)
	appRec := reconciler.NewApplicationReconciler(
		appProvider,
		fetcher,
		backend,
		stStore,
		logger,
	)
	appRec.Projects = projects
	appRec.Audit = auditStore
	appRec.Admission = admissionConfig
	appRec.ArtifactPins = pins
	appRec.JobPolicy = jobPolicy

	// Sources:
	// 1. Periodic resync source enumerating all declared Applications
	periodicSrc := operator.NewPeriodicSource(*resyncInterval, func(ctx context.Context) ([]operator.Key, error) {
		apps, err := appProvider.ListApplications(ctx)
		if err != nil {
			return nil, err
		}
		keys := make([]operator.Key, 0, len(apps))
		for _, a := range apps {
			keys = append(keys, operator.Key{
				Kind:      "Application",
				Namespace: a.Namespace,
				Name:      a.Name,
			})
		}
		if err := appRec.MarkOrphans(ctx, apps); err != nil {
			logger.Warn("could not update orphaned application statuses", "error", err)
		}
		return keys, nil
	})
	periodicSrc.Logger = logger

	// 2. Git PollerSource checking repositories for new commits
	gitPollerSrc := git.NewPollerSource(fetcher, appProvider.ListApplications, 10*time.Second)
	gitPollerSrc.Logger = logger

	controllerBuilder := operator.NewControllerBuilder(mgr).
		Named("application-controller").
		For(reconciler.KindApplication).
		Watches(periodicSrc).
		Watches(gitPollerSrc).
		WithConcurrency(*workers)

	// 3. Keep each Nomad region and namespace on its own event stream.
	for _, source := range nomadEventSources(mgr.Client(), nomadCfg.Region, eventNamespaces, regionalClients, appRec.NomadEventMapper(), logger) {
		controllerBuilder.Watches(source)
	}

	// 4. WebhookSource receiving Git push webhooks for immediate reconciliation
	var webhookSrc *webhook.WebhookSource
	if !projects.Configured() || *webhookSecret != "" {
		webhookSrc = webhook.NewWebhookSource(func(ctx context.Context) ([]spec.Application, error) {
			apps, err := appProvider.ListApplications(ctx)
			if err != nil {
				return nil, err
			}
			return slices.DeleteFunc(apps, func(app spec.Application) bool { return projects.ValidateApplication(app) != nil }), nil
		}, *webhookSecret, logger)
		controllerBuilder.Watches(webhookSrc)
	}

	controller, err := controllerBuilder.Build(appRec)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *pprofAddr != "" {
		pprofMux := http.NewServeMux()
		pprofMux.HandleFunc("/debug/pprof/", pprof.Index)
		pprofMux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		pprofMux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		pprofMux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		pprofMux.HandleFunc("/debug/pprof/trace", pprof.Trace)
		pprofMux.Handle("/debug/pprof/allocs", pprof.Handler("allocs"))
		pprofMux.Handle("/debug/pprof/block", pprof.Handler("block"))
		pprofMux.Handle("/debug/pprof/goroutine", pprof.Handler("goroutine"))
		pprofMux.Handle("/debug/pprof/heap", pprof.Handler("heap"))
		pprofMux.Handle("/debug/pprof/mutex", pprof.Handler("mutex"))
		pprofMux.Handle("/debug/pprof/threadcreate", pprof.Handler("threadcreate"))
		pprofServer := &http.Server{Addr: *pprofAddr, Handler: pprofMux, ReadHeaderTimeout: 5 * time.Second}
		go func() {
			logger.Info("starting pprof server", "addr", *pprofAddr)
			if err := pprofServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				logger.Error("pprof server error", "error", err)
			}
		}()
		go func() {
			<-ctx.Done()
			shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = pprofServer.Shutdown(shutCtx)
		}()
	}

	// Start the dashboard, status API, probes, and webhook listener.
	if *listenAddr != "" {
		auth, err := configureOIDC(ctx, projects.Configured())
		if err != nil {
			return err
		}
		if *anonymousRead && auth == nil {
			return errors.New("--anonymous-read requires OIDC configuration")
		}
		if *anonymousRead && !projects.Configured() {
			return errors.New("--anonymous-read requires --projects-file with projects explicitly marked public_read")
		}
		if projects.Configured() && auth == nil {
			return errors.New("the HTTP listener requires OIDC when project policies are configured")
		}
		deploy := &deploymentHTTP{rec: appRec, enqueue: controller.Enqueue, audit: auditStore}
		deploy.configureAccess(*anonymousRead)
		if catalog, ok := appProvider.(interface {
			ListApplicationSets(context.Context) ([]string, error)
		}); ok && !projects.Configured() {
			deploy.access.ListApplicationSets = catalog.ListApplicationSets
		}
		var webhookHandler http.Handler
		if webhookSrc != nil {
			webhookHandler = webhookSrc
		}
		srv := &http.Server{
			Addr:              *listenAddr,
			Handler:           deploy.withCatalog(statusHTTPHandler(mgr, stStore, auth, deploy, webhookHandler)),
			ReadHeaderTimeout: 5 * time.Second,
		}
		go func() {
			logger.Info("starting HTTP status server", "addr", *listenAddr)
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				logger.Error("HTTP status server error", "error", err)
			}
		}()
		go func() {
			<-ctx.Done()
			shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = srv.Shutdown(shutCtx)
		}()
	}

	return mgr.Start(ctx)
}

func newGitFetcher(cacheDir, githubAppCredentialsFile string) (*git.RepositoryFetcher, error) {
	var githubApp git.GitHubAppTokenProvider
	if githubAppCredentialsFile != "" {
		provider, err := githubapp.LoadCredentials(githubAppCredentialsFile)
		if err != nil {
			return nil, fmt.Errorf("configure --github-app-credentials-file: %w", err)
		}
		githubApp = provider
	}
	return git.NewRepositoryFetcherWithGitHubApp(cacheDir, git.SSHConfig{
		RepositoryURL:  os.Getenv("TUG_GIT_SSH_REPO"),
		KeyFile:        os.Getenv("TUG_GIT_SSH_KEY_FILE"),
		KnownHostsFile: os.Getenv("TUG_GIT_SSH_KNOWN_HOSTS_FILE"),
	}, githubApp)
}

func configureOIDC(ctx context.Context, requestGroups bool) (*webui.OIDC, error) {
	cfg := webui.OIDCConfig{
		IssuerURL:     os.Getenv("TUG_OIDC_ISSUER_URL"),
		ClientID:      os.Getenv("TUG_OIDC_CLIENT_ID"),
		ClientSecret:  os.Getenv("TUG_OIDC_CLIENT_SECRET"),
		BaseURL:       os.Getenv("TUG_OIDC_BASE_URL"),
		RequestGroups: requestGroups,
	}
	groups := os.Getenv("TUG_OIDC_ALLOWED_GROUPS")
	scopes := os.Getenv("TUG_OIDC_SCOPES")
	if cfg.IssuerURL == "" && cfg.ClientID == "" && cfg.ClientSecret == "" && cfg.BaseURL == "" && groups == "" && scopes == "" {
		return nil, nil
	}
	for _, group := range strings.Split(groups, ",") {
		if group = strings.TrimSpace(group); group != "" {
			cfg.AllowedGroups = append(cfg.AllowedGroups, group)
		}
	}
	if groups != "" && len(cfg.AllowedGroups) == 0 {
		return nil, errors.New("TUG_OIDC_ALLOWED_GROUPS must contain at least one group when set")
	}
	if scopes != "" {
		cfg.Scopes = strings.FieldsFunc(scopes, func(r rune) bool { return r == ',' || r == ' ' })
		if len(cfg.Scopes) == 0 {
			return nil, errors.New("TUG_OIDC_SCOPES must contain at least one scope when set")
		}
	}
	discoveryCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	auth, err := webui.NewOIDC(discoveryCtx, cfg)
	if err != nil {
		return nil, fmt.Errorf("configure OIDC: %w", err)
	}
	return auth, nil
}

// NewStatusHTTPHandler constructs the controller's HTTP router without OIDC.
func NewStatusHTTPHandler(mgr *operator.Manager, stStore store.StatusStore, webhookHandlers ...http.Handler) http.Handler {
	return statusHTTPHandler(mgr, stStore, nil, nil, webhookHandlers...)
}

func statusHTTPHandler(mgr *operator.Manager, stStore store.StatusStore, auth *webui.OIDC, deploy *deploymentHTTP, webhookHandlers ...http.Handler) http.Handler {
	mux := http.NewServeMux()
	var access webui.Access
	if deploy != nil {
		access = deploy.access
		deploy.register(mux, auth)
	}
	webui.Register(mux, stStore, auth, access)
	if mgr != nil {
		mux.HandleFunc("/healthz", mgr.HealthzHandler())
		mux.HandleFunc("/readyz", mgr.ReadyzHandler())
	}
	mux.HandleFunc("/metrics", prometheusMetrics)
	var status http.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		statuses, err := stStore.ListStatuses(r.Context())
		if err != nil {
			http.Error(w, "Application status is unavailable", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		visible := access.FilterStatuses(r, auth, statuses)
		for i := range visible {
			visible[i] = visible[i].WithoutAuthorization()
		}
		_ = json.NewEncoder(w).Encode(visible)
	})
	if auth != nil && (deploy == nil || !deploy.access.AnonymousRead) {
		status = auth.ProtectAPI(status)
	}
	mux.Handle("/api/v1/applications", status)
	if len(webhookHandlers) > 0 && webhookHandlers[0] != nil {
		mux.Handle("/api/v1/webhooks/git", webhookHandlers[0])
		mux.Handle("/webhooks/git", webhookHandlers[0])
	}
	return mux
}

func prometheusMetrics(w http.ResponseWriter, _ *http.Request) {
	samples := []metrics.Sample{{Name: "/gc/heap/live:bytes"}, {Name: "/memory/classes/heap/objects:bytes"}, {Name: "/memory/classes/total:bytes"}, {Name: "/sched/goroutines:goroutines"}}
	metrics.Read(samples)
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprintln(w, "# HELP tug_go_goroutines Number of goroutines.")
	fmt.Fprintln(w, "# TYPE tug_go_goroutines gauge")
	fmt.Fprintf(w, "tug_go_goroutines %d\n", runtime.NumGoroutine())
	for i, sample := range samples {
		name := []string{"tug_go_heap_live_bytes", "tug_go_heap_objects_bytes", "tug_go_memory_total_bytes", "tug_go_scheduler_goroutines"}[i]
		fmt.Fprintf(w, "# TYPE %s gauge\n%s %d\n", name, name, sample.Value.Uint64())
	}
}

func runDiff(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("tug diff", flag.ContinueOnError)
	fs.SetOutput(stderr)

	appPath := fs.String("app", "", "Path to Application spec file or directory")
	nomadAddr := fs.String("nomad-addr", envOr("NOMAD_ADDR", "http://127.0.0.1:4646"), "Nomad HTTP API address")
	jobRegions := fs.String("nomad-job-regions", os.Getenv("TUG_NOMAD_JOB_REGIONS"), "JSON addresses and token file paths for regional Nomad job operations")
	admissionFile := fs.String("admission-file", os.Getenv("TUG_ADMISSION_FILE"), "Trusted Nomad admission rules JSON file")
	artifactPins := fs.String("artifact-pins", os.Getenv("TUG_ARTIFACT_PINS"), "JSON list of release artifact pins")
	cacheDir := fs.String("cache-dir", envOr("TUG_CACHE_DIR", ""), "Local directory for Git worktree cache")
	exitCode := fs.Bool("exit-code", false, "Return non-zero error when Application is OutOfSync")
	githubAppFile := fs.String("github-app-credentials-file", os.Getenv("TUG_GITHUB_APP_CREDENTIALS_FILE"), "Trusted GitHub App credentials JSON file for private GitHub repositories")

	if err := fs.Parse(args); err != nil {
		return err
	}
	admissionConfig, err := loadAdmissionFile(*admissionFile)
	if err != nil {
		return err
	}
	pins, err := jobpins.Parse(*artifactPins)
	if err != nil {
		return fmt.Errorf("--artifact-pins: %w", err)
	}
	if *appPath == "" {
		return errors.New("--app <file/dir> is required")
	}

	ctx := context.Background()
	fetcher, err := newGitFetcher(*cacheDir, *githubAppFile)
	if err != nil {
		return err
	}
	apps, err := spec.LoadApplicationsFromDirWithGenerators(ctx, *appPath, generatorFetcher(fetcher, spec.ProjectPolicy{}))
	if err != nil {
		return err
	}
	if len(apps) == 0 {
		return fmt.Errorf("no Application specs found in %s", *appPath)
	}

	nomadCfg := api.DefaultConfig()
	if *nomadAddr != "" {
		nomadCfg.Address = *nomadAddr
	}
	client, err := api.NewClient(nomadCfg)
	if err != nil {
		return err
	}

	regionalClients, err := newRegionalNomadClients(nomadCfg.Region, *jobRegions)
	if err != nil {
		return err
	}
	backend := newJobBackend(client, nomadCfg.Region, regionalClients)
	rec := reconciler.NewApplicationReconciler(
		reconciler.NewStaticAppProvider(apps...),
		fetcher,
		backend,
		store.NewMemoryStore(),
		nil,
	)
	rec.Admission = admissionConfig
	rec.ArtifactPins = pins

	anyOutOfSync := false
	for _, app := range apps {
		report, err := rec.Plan(ctx, app)
		if err != nil {
			return err
		}
		if report.SyncStatus != store.SyncStatusSynced {
			anyOutOfSync = true
		}
		fmt.Fprintf(stdout, "APPLICATION: %s/%s\n", app.Namespace, app.Name)
		fmt.Fprintf(stdout, "REVISION:    %s (target: %s)\n", report.Revision, app.Source.TargetRevision)
		fmt.Fprintf(stdout, "SYNC STATUS: %s\n", report.SyncStatus)
		fmt.Fprintf(stdout, "HEALTH:      %s\n", report.HealthStatus)
		fmt.Fprintf(stdout, "RESOURCES (%d):\n", len(report.Entries))
		for _, e := range report.Entries {
			details := e.Details
			if e.Wave != 0 {
				details = fmt.Sprintf("wave=%d, %s", e.Wave, details)
			}
			fmt.Fprintf(stdout, "  - %-10s %s/%s: sync=%s health=%s (%s)\n",
				e.Resource.Kind, e.Resource.Namespace, e.Resource.Name,
				e.Resource.Sync, e.Resource.Health, details)
			if e.ValidationMessage != "" {
				fmt.Fprintf(stdout, "      %s\n", e.ValidationMessage)
			}
			for _, placement := range e.Placement {
				fmt.Fprintf(stdout, "      %s\n", placement.Summary())
			}
		}
		fmt.Fprintln(stdout)
	}

	if *exitCode && anyOutOfSync {
		return errors.New("one or more applications are OutOfSync")
	}
	return nil
}

func runStatus(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("tug status", flag.ContinueOnError)
	fs.SetOutput(stderr)

	serverURL := fs.String("server", envOr("TUG_SERVER_URL", ""), "Controller HTTP status API URL (e.g. http://127.0.0.1:8080)")
	stateBackend := fs.String("state-backend", envOr("TUG_STATE_BACKEND", "consul"), "Direct state store backend if --server is not set: consul | nomad-var")
	consulAddr := fs.String("consul-addr", envOr("CONSUL_HTTP_ADDR", "http://127.0.0.1:8500"), "Consul HTTP address")
	consulPrefix := fs.String("consul-prefix", envOr("TUG_CONSUL_PREFIX", "tug/status"), "Consul KV prefix")
	nomadAddr := fs.String("nomad-addr", envOr("NOMAD_ADDR", "http://127.0.0.1:4646"), "Nomad HTTP API address")
	nomadVarNS := fs.String("nomad-var-namespace", envOr("TUG_NOMAD_VAR_NAMESPACE", "default"), "Nomad namespace for nomad-var status pointers")
	nomadVarPrefix := fs.String("nomad-var-prefix", envOr("TUG_NOMAD_VAR_PREFIX", "tug/status"), "Nomad variable path prefix")
	jsonOutput := fs.Bool("json", false, "Print status in JSON format")

	if err := fs.Parse(args); err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var statuses []store.ApplicationStatus
	if *serverURL != "" {
		u := strings.TrimRight(*serverURL, "/") + "/api/v1/applications"
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			return err
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return fmt.Errorf("query controller status API %s: %w", u, err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			b, _ := io.ReadAll(resp.Body)
			return fmt.Errorf("controller status API %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
		}
		if err := json.NewDecoder(resp.Body).Decode(&statuses); err != nil {
			return fmt.Errorf("decode status response: %w", err)
		}
	} else {
		nomadCfg := api.DefaultConfig()
		if *nomadAddr != "" {
			nomadCfg.Address = *nomadAddr
		}
		client, err := api.NewClient(nomadCfg)
		if err != nil {
			return err
		}
		stStore, err := buildStatusStore(*stateBackend, client, *consulAddr, *consulPrefix, *nomadVarNS, *nomadVarPrefix)
		if err != nil {
			return err
		}
		statuses, err = stStore.ListStatuses(ctx)
		if err != nil {
			return err
		}
	}

	if *jsonOutput {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(statuses)
	}

	tw := tabwriter.NewWriter(stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "NAMESPACE\tNAME\tSYNC\tHEALTH\tREVISION\tRESOURCES\tMESSAGE")
	for _, st := range statuses {
		rev := st.LastSyncedRevision
		if len(rev) > 7 {
			rev = rev[:7]
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%d\t%s\n",
			st.Namespace, st.Application, st.SyncStatus, st.HealthStatus, rev, len(st.ManagedResources), st.Message)
	}
	return tw.Flush()
}

func buildStatusStore(backend string, nomadClient *api.Client, consulAddr, consulPrefix, nomadVarNS, nomadVarPrefix string) (store.StatusStore, error) {
	switch strings.ToLower(strings.TrimSpace(backend)) {
	case "consul":
		return store.NewConsulStore(store.ConsulConfig{
			Address: consulAddr,
			Token:   os.Getenv("CONSUL_HTTP_TOKEN"),
			Prefix:  consulPrefix,
		}), nil
	case "nomad-var", "nomadvar", "nomad":
		return store.NewNomadVarStore(nomadClient, nomadVarNS, nomadVarPrefix), nil
	case "memory", "mem":
		return store.NewMemoryStore(), nil
	default:
		return nil, fmt.Errorf("unknown --state-backend %q (expected consul, nomad-var, or memory)", backend)
	}
}

func buildAuditStore(backend string, nomadClient *api.Client, consulAddr, consulPrefix, nomadVarNS, nomadVarPrefix string) (store.AuditStore, error) {
	switch strings.ToLower(strings.TrimSpace(backend)) {
	case "consul":
		return store.NewConsulAuditStore(store.ConsulAuditConfig{
			Address: consulAddr,
			Token:   os.Getenv("CONSUL_HTTP_TOKEN"),
			Prefix:  consulPrefix,
		}), nil
	case "nomad-var", "nomadvar", "nomad":
		return store.NewNomadVarAuditStore(nomadClient, nomadVarNS, nomadVarPrefix), nil
	case "memory", "mem":
		return store.NewMemoryAuditStore(), nil
	default:
		return nil, fmt.Errorf("unknown --audit-backend %q (expected consul, nomad-var, or memory)", backend)
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
