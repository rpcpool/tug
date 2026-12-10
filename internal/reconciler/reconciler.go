// Package reconciler implements the ApplicationReconciler and Nomad resource
// synchronization logic built on top of internal/operator.
package reconciler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/admission"
	"github.com/rpcpool/triton/internal/git"
	"github.com/rpcpool/triton/internal/jobblobs"
	"github.com/rpcpool/triton/internal/jobpins"
	"github.com/rpcpool/triton/internal/manifest"
	"github.com/rpcpool/triton/internal/operator"
	"github.com/rpcpool/triton/internal/spec"
	"github.com/rpcpool/triton/internal/store"
)

const (
	// KindApplication is the canonical operator Key.Kind for tug Applications.
	KindApplication = "Application"

	// MetaManagedBy is stamped onto managed Nomad jobs and namespaces.
	MetaManagedBy = "tug.managed-by"
	// MetaManagedByValue is the canonical manager identifier.
	MetaManagedByValue = "tug"
	// MetaApp identifies the owning Application name.
	MetaApp = "tug.app"
	// MetaAppNamespace identifies the owning Application namespace.
	MetaAppNamespace = "tug.namespace"
	// MetaRevision records the Git commit SHA that last reconciled the resource.
	MetaRevision = "tug.revision"
)

// NomadJobsAPI abstracts Nomad's Jobs client for reconciliation and unit testing.
type NomadJobsAPI interface {
	Info(jobID string, q *api.QueryOptions) (*api.Job, *api.QueryMeta, error)
	Plan(job *api.Job, diff bool, q *api.WriteOptions) (*api.JobPlanResponse, *api.WriteMeta, error)
	Register(job *api.Job, q *api.WriteOptions) (*api.JobRegisterResponse, *api.WriteMeta, error)
	Deregister(jobID string, purge bool, q *api.WriteOptions) (string, *api.WriteMeta, error)
	ParseHCL(jobHCL string, canonicalize bool) (*api.Job, error)
}

// NomadNamespacesAPI abstracts Nomad's Namespaces client.
type NomadNamespacesAPI interface {
	Info(name string, q *api.QueryOptions) (*api.Namespace, *api.QueryMeta, error)
	Register(namespace *api.Namespace, q *api.WriteOptions) (*api.WriteMeta, error)
	Delete(namespace string, q *api.WriteOptions) (*api.WriteMeta, error)
}

// NomadQuotasAPI abstracts Nomad's Quotas client.
type NomadQuotasAPI interface {
	Info(name string, q *api.QueryOptions) (*api.QuotaSpec, *api.QueryMeta, error)
	Register(spec *api.QuotaSpec, q *api.WriteOptions) (*api.WriteMeta, error)
	Delete(quota string, q *api.WriteOptions) (*api.WriteMeta, error)
}

// NomadVolumesAPI abstracts Nomad's CSIVolumes client.
type NomadVolumesAPI interface {
	Info(id string, q *api.QueryOptions) (*api.CSIVolume, *api.QueryMeta, error)
	Register(vol *api.CSIVolume, w *api.WriteOptions) (*api.WriteMeta, error)
	Deregister(id string, force bool, w *api.WriteOptions) error
}

// NomadVariablesAPI abstracts Nomad's Variables client.
type NomadVariablesAPI interface {
	Read(path string, q *api.QueryOptions) (*api.Variable, *api.QueryMeta, error)
	CheckedUpdate(v *api.Variable, q *api.WriteOptions) (*api.Variable, *api.WriteMeta, error)
	Delete(path string, q *api.WriteOptions) (*api.WriteMeta, error)
}

// NomadBackend bundles the Nomad API sub-clients required by ApplicationReconciler.
type NomadBackend struct {
	Jobs             NomadJobsAPI
	JobRegions       map[string]NomadJobsAPI
	DefaultJobRegion string
	Namespaces       NomadNamespacesAPI
	Quotas           NomadQuotasAPI
	Volumes          NomadVolumesAPI
	Variables        NomadVariablesAPI
}

func (n NomadBackend) jobsForRegion(region string) NomadJobsAPI {
	if jobs := n.JobRegions[region]; jobs != nil {
		return jobs
	}
	if len(n.JobRegions) > 0 && region != "" && region != n.DefaultJobRegion {
		return nil
	}
	return n.Jobs
}

// NewNomadBackend constructs a NomadBackend from a standard Nomad *api.Client.
func NewNomadBackend(client *api.Client) NomadBackend {
	if client == nil {
		return NomadBackend{}
	}
	return NomadBackend{
		Jobs:       client.Jobs(),
		Namespaces: client.Namespaces(),
		Quotas:     client.Quotas(),
		Volumes:    client.CSIVolumes(),
		Variables:  client.Variables(),
	}
}

// ApplicationProvider resolves desired Application specs by key or lists all Applications.
type ApplicationProvider interface {
	GetApplication(ctx context.Context, namespace, name string) (*spec.Application, error)
	ListApplications(ctx context.Context) ([]spec.Application, error)
}

// DirectoryAppProvider loads Application specs from a local directory or file.
type DirectoryAppProvider struct {
	Dir              string
	GeneratorFetcher spec.GeneratorFetcher
}

// ListApplications implements ApplicationProvider.
func (d *DirectoryAppProvider) ListApplications(ctx context.Context) ([]spec.Application, error) {
	return spec.LoadApplicationsFromDirWithGenerators(ctx, d.Dir, d.GeneratorFetcher)
}

func (d *DirectoryAppProvider) ListApplicationSets(_ context.Context) ([]string, error) {
	specs, err := spec.ReadApplications(d.Dir)
	if err != nil {
		return nil, err
	}
	return specs.ApplicationSetNames(), nil
}

// GetApplication implements ApplicationProvider.
func (d *DirectoryAppProvider) GetApplication(ctx context.Context, namespace, name string) (*spec.Application, error) {
	if namespace == "" {
		namespace = "default"
	}
	apps, err := d.ListApplications(ctx)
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

// StaticAppProvider holds an in-memory map of Application specs.
type StaticAppProvider struct {
	mu   sync.RWMutex
	apps map[string]spec.Application
}

// NewStaticAppProvider creates a StaticAppProvider initialized with apps.
func NewStaticAppProvider(apps ...spec.Application) *StaticAppProvider {
	p := &StaticAppProvider{
		apps: make(map[string]spec.Application, len(apps)),
	}
	for _, a := range apps {
		a.ApplyDefaults()
		p.apps[a.KeyName()] = a
	}
	return p
}

// Set upserts an Application into StaticAppProvider.
func (s *StaticAppProvider) Set(app spec.Application) {
	app.ApplyDefaults()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.apps[app.KeyName()] = app
}

// GetApplication implements ApplicationProvider.
func (s *StaticAppProvider) GetApplication(_ context.Context, namespace, name string) (*spec.Application, error) {
	if namespace == "" {
		namespace = "default"
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	app, ok := s.apps[namespace+"/"+name]
	if !ok {
		return nil, nil
	}
	return &app, nil
}

// ListApplications implements ApplicationProvider.
func (s *StaticAppProvider) ListApplications(_ context.Context) ([]spec.Application, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]spec.Application, 0, len(s.apps))
	for _, a := range s.apps {
		out = append(out, a)
	}
	return out, nil
}

// DiffEntry describes the sync and health state of a single resource during Diff/Reconcile.
type DiffEntry struct {
	owned             bool
	Wave              int
	Resource          store.ResourceRef
	Drifted           bool
	Pruned            bool
	Details           string
	Placement         []PlacementFinding
	PolicyFindings    []JobFinding
	ValidationMessage string
	Blocked           bool
}

// PlanReport summarizes the result of comparing an Application's desired manifests against Nomad.
type PlanReport struct {
	dryRun             bool
	waitFinalWave      bool
	waitingRollout     string
	rolloutStarted     bool
	rolloutFingerprint string
	hookRun            string
	hooks              []store.HookStatus
	waitingHook        string
	waitingWave        *int
	previous           *store.ApplicationStatus
	Application        spec.Application
	Revision           string
	Bundle             *manifest.Bundle
	Entries            []DiffEntry
	Orphaned           []store.ResourceRef
	SyncStatus         store.SyncStatusCode
	HealthStatus       store.HealthStatusCode
	CheckHooks         bool
}

// ApplicationReconciler reconciles tug Applications by fetching desired manifests
// from Git, comparing them against live Nomad resources, applying updates when
// automated sync or self-healing is enabled, pruning removed resources when
// prune is enabled, and recording compact status in StatusStore.
type ApplicationReconciler struct {
	resourceWriteMu    sync.Mutex
	resourceClaims     map[string]resourceClaim
	Apps               ApplicationProvider
	Fetcher            git.Fetcher
	Nomad              NomadBackend
	Store              store.StatusStore
	Audit              store.AuditStore
	Logger             *slog.Logger
	Projects           spec.ProjectPolicy
	JobPolicy          JobPolicy
	ArtifactPins       jobpins.Pins
	Admission          admission.Config
	BinaryVerification jobblobs.Config
	applicationLocks   [64]sync.Mutex
	rolloutMu          sync.Mutex

	ownerMu        sync.RWMutex
	resourceOwners map[string]operator.Key
	eventAddresses map[operator.Key][]string
}

// NewApplicationReconciler creates a ready-to-use ApplicationReconciler.
func NewApplicationReconciler(apps ApplicationProvider, fetcher git.Fetcher, nomad NomadBackend, st store.StatusStore, logger *slog.Logger) *ApplicationReconciler {
	if logger == nil {
		logger = slog.Default()
	}
	return &ApplicationReconciler{
		Apps:           apps,
		Fetcher:        fetcher,
		Nomad:          nomad,
		Store:          st,
		Logger:         logger,
		resourceOwners: make(map[string]operator.Key),
		eventAddresses: make(map[operator.Key][]string),
	}
}

// Reconcile implements operator.Reconciler.
func (r *ApplicationReconciler) Reconcile(ctx context.Context, req operator.Request) (operator.Result, error) {
	ns := req.Key.Namespace
	if ns == "" {
		ns = "default"
	}
	defer r.lockApplication(ns + "/" + req.Key.Name)()
	app, err := r.Apps.GetApplication(ctx, ns, req.Key.Name)
	if err != nil {
		return operator.Result{}, fmt.Errorf("get application %s/%s: %w", ns, req.Key.Name, err)
	}
	if app == nil {
		r.replaceEventOwners(operator.Key{Kind: KindApplication, Namespace: ns, Name: req.Key.Name}, "", nil)
		return operator.Result{}, nil
	}
	app.ApplyDefaults()

	var previous *store.ApplicationStatus
	if r.Store != nil {
		previous, err = r.Store.GetStatus(ctx, app.Namespace, app.Name)
		if err != nil {
			return operator.Result{}, err
		}
	}
	if previous != nil && r.Projects.Configured() && !previous.ProjectMatches(app.Project) {
		return operator.Result{}, ErrOperationDenied
	}
	options := syncOptions{}
	var pending *store.SyncOperation
	if previous != nil {
		pending = previous.PendingSync
		if control := previous.RolloutControl; control != nil {
			if control.State == store.RolloutPaused {
				return operator.Result{}, nil
			}
			if control.State == store.RolloutCancelled {
				options.cancelledRevision = control.Revision
			}
		}
	}
	applied := *app
	if previous != nil && previous.RevisionOverride != nil {
		applied.Source.TargetRevision = previous.RevisionOverride.Revision
	}
	if pending != nil {
		options.manual = true
		options.operationID = pending.ID
		options.hookConfiguration = ConfigurationDigest(*app)
		applied.Source.TargetRevision = pending.Revision
		if !r.allowsPending(*app, pending) {
			err = ErrOperationDenied
		} else if r.ConfigurationDigest(*app) != pending.Configuration {
			err = fmt.Errorf("application configuration changed since sync was requested")
		} else if time.Since(pending.RequestedAt)-pending.PausedFor > manualSyncTimeout {
			err = fmt.Errorf("deployment exceeded the %s sync deadline", manualSyncTimeout)
		}
	}
	var report *PlanReport
	if err == nil {
		report, err = r.evaluateAndSync(ctx, applied, options)
	}
	if errors.Is(err, errCancelledRevision) {
		return operator.Result{}, nil
	}
	if err != nil {
		if ctx.Err() != nil {
			return operator.Result{}, ctx.Err()
		}
		if statusErr := r.recordErrorStatus(ctx, *app, report, err); statusErr != nil {
			return operator.Result{}, errors.Join(err, statusErr)
		}
		if pending != nil {
			status, loadErr := r.Store.GetStatus(ctx, app.Namespace, app.Name)
			if loadErr != nil {
				return operator.Result{}, loadErr
			}
			if status == nil {
				status = previous
			}
			if errors.Is(err, ErrOperationDenied) && pending.Authorization == nil && pending.Action == "rollback" &&
				status.RevisionOverride != nil && status.RevisionOverride.Revision == pending.Revision {
				status.RevisionOverride = nil
			}
			advanceOperation(status, *pending, report, err)
			if saveErr := r.Store.PutStatus(ctx, *status); saveErr != nil {
				return operator.Result{}, saveErr
			}
			if auditErr := r.recordAudit(ctx, *app, operationSubject(*pending), pending.Actor, pending.Action, pending.Revision, pending.ID, "failed"); auditErr != nil {
				return operator.Result{}, errors.Join(err, auditErr)
			}
		}
		return operator.Result{}, err
	}

	resources := report.managedResources(true)

	appKey := operator.Key{Kind: KindApplication, Namespace: app.Namespace, Name: app.Name}
	r.replaceEventOwners(appKey, app.Destination.Region, resources)

	msg := fmt.Sprintf("reconciled %d resources at revision %s", len(resources), shortRev(report.Revision))
	if report.waitingRollout != "" {
		msg = report.waitingRollout
	} else if report.waitingHook != "" {
		msg = report.waitingHook
	} else if report.waitingWave != nil {
		msg = fmt.Sprintf("waiting for sync wave %d at revision %s", *report.waitingWave, shortRev(report.Revision))
	} else if report.SyncStatus == store.SyncStatusOutOfSync {
		msg = fmt.Sprintf("application out of sync at revision %s", shortRev(report.Revision))
	}
	lastSyncedRevision := ""
	if report.SyncStatus == store.SyncStatusSynced {
		lastSyncedRevision = report.Revision
	} else if report.previous != nil {
		lastSyncedRevision = report.previous.LastSyncedRevision
	}

	status := store.ApplicationStatus{
		Application:          app.Name,
		Project:              app.Project,
		ApplicationSet:       app.ApplicationSet,
		RegionalDeployment:   app.RegionalDeployment,
		DestinationRegion:    app.Destination.Region,
		DestinationNamespace: app.Destination.Namespace,
		OrphanedResources:    report.unprunedResources(),
		Namespace:            app.Namespace,
		SyncStatus:           report.SyncStatus,
		HealthStatus:         report.HealthStatus,
		LastSyncedRevision:   lastSyncedRevision,
		TargetRevision:       app.Source.TargetRevision,
		RolloutRevision:      report.Revision,
		InventoryDigest:      store.ComputeInventoryDigest(resources),
		ManagedResources:     resources,
		Message:              msg,
		UpdatedAt:            time.Now().UTC(),
	}
	status.HookRun, status.Hooks = report.hookRun, report.hooks
	if app.Rollout != nil {
		status.RolloutFingerprint = report.rolloutFingerprint
		status.RolloutStarted = report.rolloutStarted
		if previous != nil && previous.RolloutRevision == report.Revision && previous.RolloutFingerprint == report.rolloutFingerprint {
			status.RolloutStarted = status.RolloutStarted || previous.RolloutStarted
		}
	}
	if previous != nil {
		status.SyncHistory = previous.SyncHistory
		status.VersionHistory = previous.VersionHistory
		status.RevisionOverride = previous.RevisionOverride
	}
	if pending != nil {
		advanceOperation(&status, *pending, report, syncFailure(report))
	}
	versionDeployed := report.SyncStatus == store.SyncStatusSynced && !report.isWaiting() &&
		(len(status.VersionHistory) == 0 || status.VersionHistory[0].Revision != report.Revision)
	if versionDeployed {
		actor, action := "automation", "deploy"
		if pending != nil {
			actor, action = pending.Actor, pending.Action
			if action == "" {
				action = "sync"
			}
		}
		status.VersionHistory = append([]store.ApplicationVersion{{
			Revision: report.Revision, Actor: actor, Action: action, DeployedAt: time.Now().UTC(),
		}}, status.VersionHistory...)
		if len(status.VersionHistory) > versionHistoryLimit {
			status.VersionHistory = status.VersionHistory[:versionHistoryLimit]
		}
		subject, actor, action, operationID := "automation", "automation", "deploy", ""
		if pending != nil {
			subject, actor, action, operationID = operationSubject(*pending), pending.Actor, pending.Action, pending.ID
		}
		if err := r.recordAudit(ctx, *app, subject, actor, action, report.Revision, operationID, "succeeded"); err != nil {
			return operator.Result{}, fmt.Errorf("record deployment audit event: %w", err)
		}
	}
	if pending != nil && !report.isWaiting() && !versionDeployed {
		outcome := "succeeded"
		if syncFailure(report) != nil {
			outcome = "failed"
		}
		if err := r.recordAudit(ctx, *app, operationSubject(*pending), pending.Actor, pending.Action, pending.Revision, pending.ID, outcome); err != nil {
			return operator.Result{}, fmt.Errorf("record sync operation audit event: %w", err)
		}
	}
	if r.Store != nil {
		if err := r.Store.PutStatus(ctx, status); err != nil {
			return operator.Result{}, fmt.Errorf("persist application status: %w", err)
		}
	}

	if report.isWaiting() {
		return operator.Result{RequeueAfter: 2 * time.Second}, nil
	}
	return operator.Result{}, nil
}

// Plan computes the diff between an Application's desired manifests and live Nomad state
// without mutating Nomad.
func (r *ApplicationReconciler) Plan(ctx context.Context, app spec.Application) (*PlanReport, error) {
	app.ApplyDefaults()
	if r.Store != nil {
		status, err := r.Store.GetStatus(ctx, app.Namespace, app.Name)
		if err != nil {
			return nil, err
		}
		if status != nil && status.RevisionOverride != nil {
			app.Source.TargetRevision = status.RevisionOverride.Revision
		}
	}
	return r.PlanConfigured(ctx, app)
}

// PlanConfigured computes a plan for the revision configured in the Application,
// ignoring any active rollback pin.
func (r *ApplicationReconciler) PlanConfigured(ctx context.Context, app spec.Application) (*PlanReport, error) {
	app.ApplyDefaults()
	report, err := r.evaluateAndSync(ctx, app, syncOptions{dryRun: true})
	if err != nil {
		return nil, err
	}
	return report, nil
}

// PlanRevision computes a dry-run plan for the supplied immutable Git revision.
func (r *ApplicationReconciler) PlanRevision(ctx context.Context, app spec.Application, revision string) (*PlanReport, error) {
	if !fullRevision.MatchString(revision) {
		return nil, errors.New("revision must be a full Git commit ID")
	}
	app.ApplyDefaults()
	app.Source.TargetRevision = revision
	report, err := r.evaluateAndSync(ctx, app, syncOptions{dryRun: true})
	if err != nil {
		return nil, err
	}
	return report, nil
}

func (r *ApplicationReconciler) evaluateAndSync(ctx context.Context, app spec.Application, options syncOptions) (*PlanReport, error) {
	if err := r.Projects.ValidateApplication(app); err != nil {
		return nil, err
	}
	jobs := r.Nomad.jobsForRegion(app.Destination.Region)
	region := app.Destination.Region
	regionalClients := len(r.Nomad.JobRegions) > 0
	if regionalClients {
		if jobs == nil {
			return nil, fmt.Errorf("no Nomad job client for region %q", region)
		}
		if region == "" {
			region = r.Nomad.DefaultJobRegion
		}
	}
	if options.dryRun && r.Projects.Configured() && r.Store != nil {
		status, err := r.Store.GetStatus(ctx, app.Namespace, app.Name)
		if err != nil {
			return nil, err
		}
		if status != nil && !status.ProjectMatches(app.Project) {
			return nil, ErrOperationDenied
		}
	}
	if r.Fetcher == nil {
		return nil, fmt.Errorf("git fetcher is not configured")
	}
	checkout, err := r.Fetcher.Fetch(ctx, app.Source)
	if err != nil {
		return nil, fmt.Errorf("fetch source for %s: %w", app.KeyName(), err)
	}
	defer checkout.Release()

	if options.cancelledRevision != "" && options.cancelledRevision == checkout.Revision {
		return nil, errCancelledRevision
	}

	if options.manual && checkout.Revision != app.Source.TargetRevision {
		return nil, fmt.Errorf("manual sync requested revision %s, fetched %s", app.Source.TargetRevision, checkout.Revision)
	}

	var fallbackParser manifest.JobHCLParser
	if jobs != nil {
		fallbackParser = jobs.ParseHCL
	}
	var variableParser func(*api.JobsParseRequest) (*api.Job, error)
	if jobs, ok := jobs.(interface {
		ParseHCLOpts(*api.JobsParseRequest) (*api.Job, error)
	}); ok {
		variableParser = jobs.ParseHCLOpts
	}
	bundle, err := manifest.LoadDir(checkout.ManifestDir, manifest.LoaderOptions{
		DefaultNamespace:       app.Destination.Namespace,
		DefaultRegion:          region,
		Project:                app.Project,
		JobParser:              fallbackParser,
		JobParserWithVariables: variableParser,
		Variables:              app.Source.Variables,
		ArtifactPins:           r.ArtifactPins,
		Admission:              r.Admission,
		BinaryVerification:     r.BinaryVerification,
	})
	checkout.Release()
	if err != nil {
		return nil, fmt.Errorf("load manifests for %s: %w", app.KeyName(), err)
	}

	for _, ref := range bundle.Inventory {
		if err := r.validateResource(app, ref); err != nil {
			return nil, err
		}
	}
	checkRegion := r.Projects.Configured() || app.RegionalDeployment != "" || regionalClients
	if checkRegion || r.JobPolicy != nil {
		for _, manifest := range bundle.Jobs {
			job := manifest.Job
			if job.IsMultiregion() || (checkRegion && job.Region != nil && *job.Region != "" && *job.Region != region) {
				return nil, fmt.Errorf("job %s must use the authorized application region", *job.ID)
			}
		}
	}
	for _, quota := range bundle.Quotas {
		for _, limit := range quota.Quota.Limits {
			if limit != nil {
				if err := r.Projects.ValidateResource(app, string(store.ResourceKindQuota), limit.Region, app.Destination.Namespace); err != nil {
					return nil, err
				}
			}
		}
	}
	var prevStatus *store.ApplicationStatus
	if r.Store != nil {
		prevStatus, err = r.Store.GetStatus(ctx, app.Namespace, app.Name)
		if err != nil {
			return nil, fmt.Errorf("read application status: %w", err)
		}
	}

	shouldApply := !options.dryRun && (options.manual || app.SyncPolicy.Automated || (app.SyncPolicy.SelfHeal && prevStatus != nil && prevStatus.LastSyncedRevision == checkout.Revision))

	report := &PlanReport{
		dryRun:       options.dryRun,
		Application:  app,
		Revision:     checkout.Revision,
		Bundle:       bundle,
		SyncStatus:   store.SyncStatusSynced,
		HealthStatus: store.HealthStatusHealthy,
		previous:     prevStatus,
		CheckHooks: slices.ContainsFunc(bundle.Hooks, func(hook manifest.HookManifest) bool {
			target := admission.Context{Project: app.Project, Namespace: *hook.Job.Namespace}
			return r.jobPlanRequired(app) || r.Admission.ChecksJobImages(target, hook.Job)
		}),
	}
	if app.Rollout != nil {
		report.rolloutFingerprint = app.Rollout.Fingerprint
		if pins := r.ArtifactPins.Digest(); pins != "" {
			report.rolloutFingerprint += "/" + pins
		}
		if digest := r.Admission.Digest(); digest != "" {
			report.rolloutFingerprint += "/admission/" + digest
		}
		if digest := r.BinaryVerification.Digest(); digest != "" {
			report.rolloutFingerprint += "/binary-verification/" + digest
		}
	}
	report.waitFinalWave = options.manual || app.Rollout != nil || len(bundle.Hooks) > 0

	if len(bundle.Inventory) == 0 && !app.SyncPolicy.AllowEmpty {
		if prevStatus != nil {
			report.Orphaned = append(report.Orphaned, prevStatus.ManagedResources...)
		}
		return report, fmt.Errorf("application %s has an empty manifest bundle; set sync_policy.allow_empty to allow it", app.KeyName())
	}
	if prevStatus != nil && len(prevStatus.ManagedResources) > 0 && prevStatus.DestinationNamespace != "" && prevStatus.DestinationRegion != app.Destination.Region {
		return report, fmt.Errorf("application %s changes region from %q to %q with resources still managed", app.KeyName(), prevStatus.DestinationRegion, app.Destination.Region)
	}
	for _, hook := range bundle.Hooks {
		if regionalClients && (hook.Job.IsMultiregion() || (hook.Job.Region != nil && *hook.Job.Region != "" && *hook.Job.Region != region)) {
			return report, fmt.Errorf("hook %s must use the authorized application region", *hook.Job.ID)
		}
		if err := r.validateResource(app, store.ResourceRef{Kind: store.ResourceKindJob, Namespace: *hook.Job.Namespace, Name: *hook.Job.ID}); err != nil {
			return report, err
		}
	}
	if shouldApply {
		if err := r.authorizeRollout(ctx, app, report); err != nil {
			return report, err
		}
		if report.waitingRollout != "" {
			report.SyncStatus, report.HealthStatus = store.SyncStatusOutOfSync, store.HealthStatusProgressing
			if prevStatus != nil {
				report.hookRun, report.hooks = prevStatus.HookRun, prevStatus.Hooks
			}
			return report, nil
		}
	}
	if prevStatus != nil {
		report.hookRun, report.hooks = prevStatus.HookRun, prevStatus.Hooks
	}
	if shouldApply && len(bundle.Hooks) > 0 {
		digest := options.hookConfiguration
		if digest == "" {
			digest = ConfigurationDigest(app)
		}
		prefix := report.Revision + "/" + digest + "/"
		run := prefix + options.operationID
		if options.operationID == "" && strings.HasPrefix(report.hookRun, prefix) {
			run = report.hookRun
		}
		if report.hookRun != run {
			report.hookRun, report.hooks = run, nil
		}
		if err := r.runHooks(ctx, app, report, "PreSync"); err != nil || report.waitingHook != "" {
			return report, err
		}
	}

	if err := r.syncWaves(ctx, app, report, shouldApply); err != nil {
		return report, err
	}
	if shouldApply && report.waitingWave == nil {
		if err := r.runHooks(ctx, app, report, "PostSync"); err != nil || report.waitingHook != "" {
			return report, err
		}
	}

	// Identify and prune resources removed from the desired inventory.
	if prevStatus != nil && len(prevStatus.ManagedResources) > 0 {
		desiredSet := make(map[string]struct{}, len(bundle.Inventory))
		for _, item := range bundle.Inventory {
			desiredSet[item.Key()] = struct{}{}
		}
		ordered := slices.Clone(prevStatus.ManagedResources)
		slices.SortStableFunc(ordered, func(a, b store.ResourceRef) int { return pruneRank(a.Kind) - pruneRank(b.Kind) })
		for _, prev := range ordered {
			if _, stillDesired := desiredSet[prev.Key()]; !stillDesired {
				report.Orphaned = append(report.Orphaned, prev)
				if shouldApply && app.SyncPolicy.Prune && report.waitingWave == nil {
					if err := r.pruneResource(ctx, app, prev); err != nil {
						return report, fmt.Errorf("prune orphaned resource %s: %w", prev.Key(), err)
					}
					report.Entries = append(report.Entries, DiffEntry{
						Resource: prev,
						Pruned:   true,
						Details:  "pruned orphaned resource",
					})
				} else {
					report.SyncStatus = store.SyncStatusOutOfSync
				}
			}
		}
	}

	// Aggregate SyncStatus and HealthStatus
	for _, e := range report.Entries {
		if e.Pruned {
			continue
		}
		if e.Resource.Sync == store.SyncStatusOutOfSync {
			report.SyncStatus = store.SyncStatusOutOfSync
		}
		switch e.Resource.Health {
		case store.HealthStatusDegraded:
			report.HealthStatus = store.HealthStatusDegraded
		case store.HealthStatusMissing:
			if report.HealthStatus != store.HealthStatusDegraded {
				report.HealthStatus = store.HealthStatusMissing
			}
		case store.HealthStatusProgressing:
			if report.HealthStatus == store.HealthStatusHealthy {
				report.HealthStatus = store.HealthStatusProgressing
			}
		}
	}

	return report, nil
}

func stampOwnershipMeta(meta map[string]string, app spec.Application, revision string) map[string]string {
	out := make(map[string]string, len(meta)+4)
	for k, v := range meta {
		out[k] = v
	}
	out[MetaManagedBy] = MetaManagedByValue
	out[MetaApp] = app.Name
	out[MetaAppNamespace] = app.Namespace
	if revision != "" {
		out[MetaRevision] = revision
	}
	return out
}

func isOwnedByApp(meta map[string]string, app spec.Application) bool {
	if len(meta) == 0 {
		return false
	}
	return meta[MetaManagedBy] == MetaManagedByValue && meta[MetaApp] == app.Name && meta[MetaAppNamespace] == app.Namespace
}

// reconcileJob enters and returns with resourceWriteMu held. Image verification runs with it released.
func (r *ApplicationReconciler) reconcileJob(ctx context.Context, app spec.Application, revision string, jm manifest.JobManifest, apply, preview bool, previous *store.ApplicationStatus, verifyImages jobImageVerifier) (DiffEntry, error) {
	desired := cloneJob(jm.Job)
	desired.Meta = stampOwnershipMeta(desired.Meta, app, revision)

	ns := app.Destination.Namespace
	if desired.Namespace != nil && *desired.Namespace != "" {
		ns = *desired.Namespace
	} else {
		desired.Namespace = &ns
	}
	jobID := *desired.ID
	desiredPool := desired.NodePool != nil && *desired.NodePool != ""
	nodePool := api.NodePoolDefault
	if desiredPool {
		nodePool = *desired.NodePool
	}

	ref := store.ResourceRef{
		Kind:      store.ResourceKindJob,
		Namespace: ns,
		NodePool:  nodePool,
		Name:      jobID,
		Hash:      jm.Hash,
		Sync:      store.SyncStatusSynced,
		Health:    store.HealthStatusHealthy,
	}

	jobs := r.Nomad.jobsForRegion(app.Destination.Region)
	if jobs == nil {
		return DiffEntry{Resource: ref, Details: "nomad jobs client not configured"}, nil
	}

	wOpts := (&api.WriteOptions{Namespace: ns, Region: app.Destination.Region}).WithContext(ctx)
	qOpts := (&api.QueryOptions{Namespace: ns, Region: app.Destination.Region}).WithContext(ctx)
	lookup := func() (*api.Job, error) {
		live, _, err := jobs.Info(jobID, qOpts)
		if err != nil && !isNotFoundErr(err) {
			return nil, fmt.Errorf("query job %s/%s: %w", ns, jobID, err)
		}
		return live, nil
	}
	observeOwnership := func(live *api.Job) ownershipState {
		if live == nil {
			return ownershipState{}
		}
		if !desiredPool && live.NodePool != nil && *live.NodePool != "" {
			ref.NodePool = *live.NodePool
		}
		ref.CreateIndex = indexValue(live.CreateIndex)
		return r.determineOwnership(ctx, app, previous, ref, ref.CreateIndex, live.Meta, true)
	}
	liveJob, err := lookup()
	if err != nil {
		return DiffEntry{}, err
	}
	ownership := observeOwnership(liveJob)
	if ownership.conflict != nil {
		return ownershipConflict(ref, ownership.conflict, apply)
	}
	owned := ownership.owned

	planResp, _, err := jobs.Plan(desired, true, wOpts)
	if err != nil {
		if r.jobPlanRequired(app) {
			ref.Sync, ref.Health = store.SyncStatusOutOfSync, store.HealthStatusUnknown
			entry := DiffEntry{
				Resource: ref, Drifted: true, owned: owned, Blocked: true,
				ValidationMessage: "Nomad job plan unavailable",
			}
			if apply {
				return entry, entry.validationError()
			}
			return entry, nil
		}
		if preview {
			ref.Sync, ref.Health = store.SyncStatusOutOfSync, store.HealthStatusUnknown
			ref.Message = "Nomad plan unavailable: " + err.Error()
			return DiffEntry{Resource: ref, Details: ref.Message, Drifted: true}, nil
		}
		return DiffEntry{}, fmt.Errorf("plan job %s/%s: %w", ns, jobID, err)
	}

	drifted := liveJob == nil || !owned || jobDiffHasChanges(planResp)

	entry := DiffEntry{Resource: ref, owned: owned, Drifted: drifted}
	details := "in sync"
	if drifted {
		details = summarizeJobDiff(planResp)
		var verifyUnlocked jobImageVerifier
		if apply || preview {
			target := admission.Context{Project: app.Project, Namespace: ns}
			if r.Admission.ChecksJobImages(target, desired) {
				verifyUnlocked = func(ctx context.Context, target admission.Context, job *api.Job) error {
					r.resourceWriteMu.Unlock()
					defer r.resourceWriteMu.Lock()
					return verifyImages(ctx, target, job)
				}
			}
			r.checkJob(ctx, app, &entry, desired, planResp, verifyUnlocked)
		}
		if apply {
			if err := entry.validationError(); err != nil {
				return entry, err
			}
			if verifyUnlocked != nil {
				if err := ctx.Err(); err != nil {
					return DiffEntry{}, err
				}
				current, err := lookup()
				if err != nil {
					return DiffEntry{}, err
				}
				currentOwnership := observeOwnership(current)
				if currentOwnership.conflict != nil {
					return ownershipConflict(ref, currentOwnership.conflict, apply)
				}
				if owned != currentOwnership.owned || !sameJobObservation(liveJob, current) {
					return DiffEntry{}, fmt.Errorf("job %s/%s changed during image verification; retry reconciliation", ns, jobID)
				}
				liveJob = current
			}
			reg, regErr := r.registerOwnedJob(desired, liveJob, wOpts)
			if regErr != nil {
				return DiffEntry{}, fmt.Errorf("register job %s/%s: %w", ns, jobID, regErr)
			}
			if liveJob == nil && reg != nil {
				ref.CreateIndex = reg.JobModifyIndex
			}
			owned = true
			ref.Sync = store.SyncStatusSynced
			ref.Health = store.HealthStatusHealthy
			details = "registered (" + details + ")"
		} else {
			ref.Sync = store.SyncStatusOutOfSync
			if liveJob == nil {
				ref.Health = store.HealthStatusMissing
			} else {
				ref.Health = computeJobHealth(liveJob)
			}
		}
	} else if liveJob != nil {
		ref.Health = computeJobHealth(liveJob)
	}

	ref.Message = details
	entry.Resource, entry.owned, entry.Details = ref, owned, details
	return entry, nil
}

func sameJobObservation(observed, current *api.Job) bool {
	if observed == nil || current == nil {
		return observed == current
	}
	left, right := indexValue(observed.JobModifyIndex), indexValue(current.JobModifyIndex)
	if left == 0 || right == 0 {
		return reflect.DeepEqual(observed, current)
	}
	return left == right && indexValue(observed.CreateIndex) == indexValue(current.CreateIndex)
}

func jobDiffHasChanges(plan *api.JobPlanResponse) bool {
	if plan == nil || plan.Diff == nil {
		return false
	}
	d := plan.Diff
	if d.Type != "" && d.Type != "None" {
		return true
	}
	for _, f := range d.Fields {
		if f != nil && f.Type != "" && f.Type != "None" {
			return true
		}
	}
	for _, o := range d.Objects {
		if o != nil && o.Type != "" && o.Type != "None" {
			return true
		}
	}
	for _, tg := range d.TaskGroups {
		if tg != nil && tg.Type != "" && tg.Type != "None" {
			return true
		}
	}
	return false
}

func summarizeJobDiff(plan *api.JobPlanResponse) string {
	if plan == nil || plan.Diff == nil {
		return "no diff"
	}
	return fmt.Sprintf("diff=%s", plan.Diff.Type)
}

func computeJobHealth(job *api.Job) store.HealthStatusCode {
	if job == nil || job.Status == nil {
		return store.HealthStatusMissing
	}
	switch *job.Status {
	case "running":
		return store.HealthStatusHealthy
	case "pending":
		return store.HealthStatusProgressing
	case "dead":
		if job.Stop != nil && *job.Stop {
			return store.HealthStatusProgressing
		}
		return store.HealthStatusDegraded
	default:
		return store.HealthStatusUnknown
	}
}

func (r *ApplicationReconciler) reconcileNamespace(ctx context.Context, app spec.Application, revision string, nsm manifest.NamespaceManifest, apply bool, previous *store.ApplicationStatus) (DiffEntry, error) {
	desired := *nsm.Namespace
	desired.Meta = stampOwnershipMeta(desired.Meta, app, revision)

	ref := store.ResourceRef{
		Kind:      store.ResourceKindNamespace,
		Namespace: "global",
		Name:      desired.Name,
		Hash:      nsm.Hash,
		Sync:      store.SyncStatusSynced,
		Health:    store.HealthStatusHealthy,
	}

	if r.Nomad.Namespaces == nil {
		return DiffEntry{Resource: ref}, nil
	}

	live, _, err := r.Nomad.Namespaces.Info(desired.Name, (&api.QueryOptions{Region: app.Destination.Region}).WithContext(ctx))
	if err != nil && !isNotFoundErr(err) {
		return DiffEntry{}, fmt.Errorf("query namespace %s: %w", desired.Name, err)
	}

	owned := false
	if live != nil {
		ref.CreateIndex = live.CreateIndex
		ownership := r.determineOwnership(ctx, app, previous, ref, ref.CreateIndex, live.Meta, true)
		if ownership.conflict != nil {
			return ownershipConflict(ref, ownership.conflict, apply)
		}
		owned = ownership.owned
	}
	drifted := live == nil || !owned ||
		live.Description != desired.Description ||
		live.Quota != desired.Quota ||
		!reflect.DeepEqual(live.Meta, desired.Meta)

	details := "in sync"
	if drifted {
		details = "namespace modified or missing"
		if apply {
			wm, err := r.Nomad.Namespaces.Register(&desired, (&api.WriteOptions{Region: app.Destination.Region}).WithContext(ctx))
			if err != nil {
				return DiffEntry{}, fmt.Errorf("register namespace %s: %w", desired.Name, err)
			}
			if live == nil {
				if wm != nil {
					ref.CreateIndex = wm.LastIndex
				}
				if ref.CreateIndex == 0 {
					created, _, readErr := r.Nomad.Namespaces.Info(desired.Name, (&api.QueryOptions{Region: app.Destination.Region}).WithContext(ctx))
					if readErr == nil && created != nil {
						ref.CreateIndex = created.CreateIndex
					}
				}
			}
			owned = true
			ref.Sync = store.SyncStatusSynced
			ref.Health = store.HealthStatusHealthy
			details = "namespace upserted"
		} else {
			ref.Sync = store.SyncStatusOutOfSync
			if live == nil {
				ref.Health = store.HealthStatusMissing
			}
		}
	}
	ref.Message = details
	return DiffEntry{Resource: ref, owned: owned, Drifted: drifted, Details: details}, nil
}

func (r *ApplicationReconciler) reconcileQuota(ctx context.Context, app spec.Application, _ string, qm manifest.QuotaManifest, apply bool, previous *store.ApplicationStatus) (DiffEntry, error) {
	desired := *qm.Quota
	ref := store.ResourceRef{
		Kind:      store.ResourceKindQuota,
		Namespace: "global",
		Name:      desired.Name,
		Hash:      qm.Hash,
		Sync:      store.SyncStatusSynced,
		Health:    store.HealthStatusHealthy,
	}
	if r.Nomad.Quotas == nil {
		return DiffEntry{Resource: ref}, nil
	}

	live, _, err := r.Nomad.Quotas.Info(desired.Name, (&api.QueryOptions{Region: app.Destination.Region}).WithContext(ctx))
	if err != nil && !isNotFoundErr(err) {
		return DiffEntry{}, fmt.Errorf("query quota %s: %w", desired.Name, err)
	}

	owned := false
	if live != nil {
		ref.CreateIndex = live.CreateIndex
		ownership := r.determineOwnership(ctx, app, previous, ref, ref.CreateIndex, nil, false)
		if ownership.conflict != nil {
			return ownershipConflict(ref, ownership.conflict, apply)
		}
		owned = ownership.owned
	}
	drifted := live == nil || !owned || live.Description != desired.Description || !quotaLimitsEqual(live.Limits, desired.Limits)
	details := "in sync"
	if drifted {
		details = "quota modified or missing"
		if apply {
			wm, err := r.Nomad.Quotas.Register(&desired, (&api.WriteOptions{Region: app.Destination.Region}).WithContext(ctx))
			if err != nil {
				return DiffEntry{}, fmt.Errorf("register quota %s: %w", desired.Name, err)
			}
			if live == nil {
				if wm != nil {
					ref.CreateIndex = wm.LastIndex
				}
				if ref.CreateIndex == 0 {
					created, _, readErr := r.Nomad.Quotas.Info(desired.Name, (&api.QueryOptions{Region: app.Destination.Region}).WithContext(ctx))
					if readErr == nil && created != nil {
						ref.CreateIndex = created.CreateIndex
					}
				}
			}
			owned = true
			ref.Sync = store.SyncStatusSynced
			ref.Health = store.HealthStatusHealthy
			details = "quota upserted"
		} else {
			ref.Sync = store.SyncStatusOutOfSync
			if live == nil {
				ref.Health = store.HealthStatusMissing
			}
		}
	}
	ref.Message = details
	return DiffEntry{Resource: ref, owned: owned, Drifted: drifted, Details: details}, nil
}

func quotaLimitsEqual(a, b []*api.QuotaLimit) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Region != b[i].Region || !reflect.DeepEqual(a[i].RegionLimit, b[i].RegionLimit) {
			return false
		}
	}
	return true
}

func (r *ApplicationReconciler) reconcileVolume(ctx context.Context, app spec.Application, _ string, vm manifest.VolumeManifest, apply bool, previous *store.ApplicationStatus) (DiffEntry, error) {
	desired := *vm.Volume
	ns := desired.Namespace
	if ns == "" {
		ns = app.Destination.Namespace
		desired.Namespace = ns
	}

	ref := store.ResourceRef{
		Kind:      store.ResourceKindVolume,
		Namespace: ns,
		Name:      desired.ID,
		Hash:      vm.Hash,
		Sync:      store.SyncStatusSynced,
		Health:    store.HealthStatusHealthy,
	}
	if r.Nomad.Volumes == nil {
		return DiffEntry{Resource: ref}, nil
	}

	qOpts := (&api.QueryOptions{Namespace: ns, Region: app.Destination.Region}).WithContext(ctx)
	wOpts := (&api.WriteOptions{Namespace: ns, Region: app.Destination.Region}).WithContext(ctx)

	live, _, err := r.Nomad.Volumes.Info(desired.ID, qOpts)
	if err != nil && !isNotFoundErr(err) {
		return DiffEntry{}, fmt.Errorf("query csi volume %s/%s: %w", ns, desired.ID, err)
	}

	owned := false
	if live != nil {
		ref.CreateIndex = live.CreateIndex
		ownership := r.determineOwnership(ctx, app, previous, ref, ref.CreateIndex, nil, false)
		if ownership.conflict != nil {
			return ownershipConflict(ref, ownership.conflict, apply)
		}
		owned = ownership.owned
	}
	drifted := live == nil || !owned ||
		live.PluginID != desired.PluginID ||
		live.RequestedCapacityMin != desired.RequestedCapacityMin ||
		live.RequestedCapacityMax != desired.RequestedCapacityMax ||
		!reflect.DeepEqual(live.Parameters, desired.Parameters)

	details := "in sync"
	if drifted {
		details = "volume modified or missing"
		if apply {
			wm, err := r.Nomad.Volumes.Register(&desired, wOpts)
			if err != nil {
				return DiffEntry{}, fmt.Errorf("register csi volume %s/%s: %w", ns, desired.ID, err)
			}
			if live == nil {
				if wm != nil {
					ref.CreateIndex = wm.LastIndex
				}
				if ref.CreateIndex == 0 {
					created, _, readErr := r.Nomad.Volumes.Info(desired.ID, qOpts)
					if readErr == nil && created != nil {
						ref.CreateIndex = created.CreateIndex
					}
				}
			}
			owned = true
			ref.Sync = store.SyncStatusSynced
			ref.Health = store.HealthStatusHealthy
			details = "volume registered"
		} else {
			ref.Sync = store.SyncStatusOutOfSync
			if live == nil {
				ref.Health = store.HealthStatusMissing
			}
		}
	}
	ref.Message = details
	return DiffEntry{Resource: ref, owned: owned, Drifted: drifted, Details: details}, nil
}

func (r *ApplicationReconciler) reconcileVariable(ctx context.Context, app spec.Application, _ string, varm manifest.VariableManifest, apply bool, previous *store.ApplicationStatus) (DiffEntry, error) {
	desired := *varm.Variable
	ns := desired.Namespace
	if ns == "" {
		ns = app.Destination.Namespace
		desired.Namespace = ns
	}

	ref := store.ResourceRef{
		Kind:      store.ResourceKindVariable,
		Namespace: ns,
		Name:      desired.Path,
		Hash:      varm.Hash,
		Sync:      store.SyncStatusSynced,
		Health:    store.HealthStatusHealthy,
	}
	if r.Nomad.Variables == nil {
		return DiffEntry{Resource: ref}, nil
	}

	qOpts := (&api.QueryOptions{Namespace: ns, Region: app.Destination.Region}).WithContext(ctx)
	wOpts := (&api.WriteOptions{Namespace: ns, Region: app.Destination.Region}).WithContext(ctx)

	live, _, err := r.Nomad.Variables.Read(desired.Path, qOpts)
	if err != nil && !isNotFoundErr(err) {
		return DiffEntry{}, fmt.Errorf("read variable %s/%s: %w", ns, desired.Path, err)
	}

	owned := false
	if live != nil {
		ref.CreateIndex = live.CreateIndex
		ownership := r.determineOwnership(ctx, app, previous, ref, ref.CreateIndex, nil, false)
		if ownership.conflict != nil {
			return ownershipConflict(ref, ownership.conflict, apply)
		}
		owned = ownership.owned
	}
	drifted := live == nil || !owned || !reflect.DeepEqual(live.Items, desired.Items)
	details := "in sync"
	if drifted {
		details = "variable modified or missing"
		if apply {
			if live != nil {
				desired.ModifyIndex = live.ModifyIndex
			} else {
				desired.ModifyIndex = 0
			}
			updated, _, err := r.Nomad.Variables.CheckedUpdate(&desired, wOpts)
			if err != nil {
				return DiffEntry{}, fmt.Errorf("checked update variable %s/%s: %w", ns, desired.Path, err)
			}
			if updated != nil {
				ref.CreateIndex = updated.CreateIndex
			}
			owned = true
			ref.Sync = store.SyncStatusSynced
			ref.Health = store.HealthStatusHealthy
			details = "variable updated via CAS"
		} else {
			ref.Sync = store.SyncStatusOutOfSync
			if live == nil {
				ref.Health = store.HealthStatusMissing
			}
		}
	}
	ref.Message = details
	return DiffEntry{Resource: ref, owned: owned, Drifted: drifted, Details: details}, nil
}

func (r *ApplicationReconciler) pruneResource(ctx context.Context, app spec.Application, ref store.ResourceRef) error {
	r.resourceWriteMu.Lock()
	defer r.resourceWriteMu.Unlock()
	if err := r.validateResource(app, ref); err != nil {
		return err
	}
	ns := ref.Namespace
	if ns == "" {
		ns = app.Destination.Namespace
	}
	q := (&api.QueryOptions{Namespace: ns, Region: app.Destination.Region}).WithContext(ctx)
	w := (&api.WriteOptions{Namespace: ns, Region: app.Destination.Region}).WithContext(ctx)
	check := func(found bool, err error, index uint64, meta map[string]string, annotated bool) (bool, error) {
		if isNotFoundErr(err) || (!found && err == nil) {
			delete(r.resourceClaims, resourceAddress(ref, app.Destination.Region))
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if (annotated && !isOwnedByApp(meta, app)) ||
			(ref.CreateIndex != 0 && ref.CreateIndex != index) ||
			(!annotated && ref.CreateIndex == 0) {
			return false, fmt.Errorf("cannot verify ownership of %s for deletion", ref.Key())
		}
		return true, nil
	}
	var err error
	switch ref.Kind {
	case store.ResourceKindJob:
		jobs := r.Nomad.jobsForRegion(app.Destination.Region)
		if jobs == nil {
			return fmt.Errorf("Nomad jobs client is required")
		}
		live, _, readErr := jobs.Info(ref.Name, q)
		var index uint64
		var meta map[string]string
		if live != nil {
			index, meta = indexValue(live.CreateIndex), live.Meta
		}
		ok, err := check(live != nil, readErr, index, meta, true)
		if err != nil || !ok {
			return err
		}
		_, _, err = jobs.Deregister(ref.Name, false, w)
		if err != nil && !isNotFoundErr(err) {
			return err
		}
	case store.ResourceKindNamespace:
		if r.Nomad.Namespaces == nil || ref.Name == "default" {
			return fmt.Errorf("cannot delete namespace %s", ref.Name)
		}
		live, _, readErr := r.Nomad.Namespaces.Info(ref.Name, q)
		var index uint64
		var meta map[string]string
		if live != nil {
			index, meta = live.CreateIndex, live.Meta
		}
		ok, err := check(live != nil, readErr, index, meta, true)
		if err != nil || !ok {
			return err
		}
		_, err = r.Nomad.Namespaces.Delete(ref.Name, w)
		if err != nil && !isNotFoundErr(err) {
			return err
		}
	case store.ResourceKindQuota:
		if r.Nomad.Quotas == nil {
			return fmt.Errorf("Nomad quotas client is required")
		}
		live, _, readErr := r.Nomad.Quotas.Info(ref.Name, q)
		var index uint64
		if live != nil {
			index = live.CreateIndex
		}
		ok, err := check(live != nil, readErr, index, nil, false)
		if err != nil || !ok {
			return err
		}
		_, err = r.Nomad.Quotas.Delete(ref.Name, w)
		if err != nil && !isNotFoundErr(err) {
			return err
		}
	case store.ResourceKindVolume:
		if r.Nomad.Volumes == nil {
			return fmt.Errorf("Nomad volumes client is required")
		}
		live, _, readErr := r.Nomad.Volumes.Info(ref.Name, q)
		var index uint64
		if live != nil {
			index = live.CreateIndex
		}
		ok, err := check(live != nil, readErr, index, nil, false)
		if err != nil || !ok {
			return err
		}
		err = r.Nomad.Volumes.Deregister(ref.Name, false, w)
		if err != nil && !isNotFoundErr(err) {
			return err
		}
	case store.ResourceKindVariable:
		if r.Nomad.Variables == nil {
			return fmt.Errorf("Nomad variables client is required")
		}
		live, _, readErr := r.Nomad.Variables.Read(ref.Name, q)
		var index uint64
		if live != nil {
			index = live.CreateIndex
		}
		ok, err := check(live != nil, readErr, index, nil, false)
		if err != nil || !ok {
			return err
		}
		if deleter, ok := r.Nomad.Variables.(interface {
			CheckedDelete(string, uint64, *api.WriteOptions) (*api.WriteMeta, error)
		}); ok {
			_, err = deleter.CheckedDelete(ref.Name, live.ModifyIndex, w)
		} else {
			_, err = r.Nomad.Variables.Delete(ref.Name, w)
		}
	default:
		return fmt.Errorf("unsupported resource kind %s", ref.Kind)
	}
	if err != nil && !isNotFoundErr(err) {
		return err
	}
	delete(r.resourceClaims, resourceAddress(ref, app.Destination.Region))
	return nil
}

func (r *ApplicationReconciler) recordErrorStatus(ctx context.Context, app spec.Application, report *PlanReport, recErr error) error {
	if r.Store == nil {
		return nil
	}
	prev, err := r.Store.GetStatus(ctx, app.Namespace, app.Name)
	if err != nil {
		return err
	}
	st := store.ApplicationStatus{
		Application:          app.Name,
		Project:              app.Project,
		ApplicationSet:       app.ApplicationSet,
		RegionalDeployment:   app.RegionalDeployment,
		DestinationNamespace: app.Destination.Namespace,
		DestinationRegion:    app.Destination.Region,
		Namespace:            app.Namespace,
		SyncStatus:           store.SyncStatusUnknown,
		HealthStatus:         store.HealthStatusDegraded,
		TargetRevision:       app.Source.TargetRevision,
		Message:              recErr.Error(),
		UpdatedAt:            time.Now().UTC(),
	}
	if prev != nil {
		st.PendingSync, st.SyncHistory = prev.PendingSync, prev.SyncHistory
		st.VersionHistory, st.RevisionOverride = prev.VersionHistory, prev.RevisionOverride
		st.Project, st.ApplicationSet = prev.Project, prev.ApplicationSet
		st.RegionalDeployment = prev.RegionalDeployment
		st.DestinationNamespace, st.DestinationRegion = prev.DestinationNamespace, prev.DestinationRegion
		st.OrphanedResources = prev.OrphanedResources
		st.Hooks, st.HookRun = prev.Hooks, prev.HookRun
		st.RolloutRevision, st.RolloutFingerprint, st.RolloutStarted = prev.RolloutRevision, prev.RolloutFingerprint, prev.RolloutStarted
		st.RolloutControl = prev.RolloutControl
		st.LastSyncedRevision = prev.LastSyncedRevision
		st.ManagedResources = prev.ManagedResources
		st.InventoryDigest = prev.InventoryDigest
	}
	if report != nil {
		if app.Rollout != nil && (st.RolloutRevision != report.Revision || st.RolloutFingerprint != report.rolloutFingerprint) {
			st.RolloutFingerprint = report.rolloutFingerprint
			st.RolloutStarted = report.rolloutStarted
		}
		st.RolloutRevision = report.Revision
		st.ManagedResources = report.managedResources(true)
		st.InventoryDigest = store.ComputeInventoryDigest(st.ManagedResources)
		st.OrphanedResources = report.unprunedResources()
		if report.hookRun != "" {
			st.HookRun, st.Hooks = report.hookRun, report.hooks
		}
	}
	return r.Store.PutStatus(ctx, st)
}

func cloneJob(in *api.Job) *api.Job {
	if in == nil {
		return nil
	}
	b, _ := json.Marshal(in)
	var out api.Job
	decoder := json.NewDecoder(bytes.NewReader(b))
	decoder.UseNumber()
	_ = decoder.Decode(&out)
	return &out
}

func isNotFoundErr(err error) bool {
	if err == nil {
		return false
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "not found") || strings.Contains(lower, "404")
}

func shortRev(rev string) string {
	if len(rev) > 7 {
		return rev[:7]
	}
	return rev
}
