package reconciler

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"time"

	"github.com/rpcpool/triton/internal/spec"
	"github.com/rpcpool/triton/internal/store"
)

type syncOptions struct {
	dryRun            bool
	manual            bool
	operationID       string
	hookConfiguration string
	cancelledRevision string
}

var (
	ErrApplicationMissing = errors.New("application not found")
	ErrSyncConflict       = errors.New("application already has a pending sync or changed since preview")
	ErrOperationDenied    = errors.New("project policy denies this operation")
	fullRevision          = regexp.MustCompile(`^(?:[a-f0-9]{40}|[a-f0-9]{64})$`)
)

const historyLimit = 10
const versionHistoryLimit = 50
const manualSyncTimeout = 30 * time.Minute

func (r *ApplicationReconciler) lockApplication(key string) func() {
	hash := sha256.Sum256([]byte(key))
	lock := &r.applicationLocks[int(hash[0])%len(r.applicationLocks)]
	lock.Lock()
	return lock.Unlock
}

func (r *ApplicationReconciler) recordAudit(ctx context.Context, app spec.Application, subject, actor, action, revision, operationID, outcome string) error {
	if r.Audit == nil {
		return nil
	}
	if action == "" {
		action = "sync"
	}
	return r.Audit.AppendAudit(ctx, store.AuditEvent{
		ID: rand.Text(), Actor: subject, ActorName: actor, Action: action,
		Project: app.Project, Target: app.Namespace + "/" + app.Name,
		Revision: revision, OperationID: operationID, Outcome: outcome, At: time.Now().UTC(),
	})
}

// ConfigurationDigest hashes the application without controller admission settings.
func ConfigurationDigest(app spec.Application) string {
	return configurationDigest(app, "", "", "")
}

// ConfigurationDigest ties a preview and manual operation to the effective configuration.
func (r *ApplicationReconciler) ConfigurationDigest(app spec.Application) string {
	return configurationDigest(app, r.ArtifactPins.Digest(), r.Admission.Digest(), r.BinaryVerification.Digest())
}

func configurationDigest(app spec.Application, pinsDigest, admissionDigest, binaryVerificationDigest string) string {
	app.ApplyDefaults()
	rollout := ""
	if app.Rollout != nil {
		rollout = app.Rollout.Fingerprint
	}
	data, _ := json.Marshal(struct {
		App                spec.Application
		Rollout            string
		ApplicationSet     string `json:",omitempty"`
		ArtifactPins       string `json:",omitempty"`
		Admission          string `json:",omitempty"`
		BinaryVerification string `json:",omitempty"`
	}{app, rollout, app.ApplicationSet, pinsDigest, admissionDigest, binaryVerificationDigest})
	hash := sha256.Sum256(data)
	return hex.EncodeToString(hash[:])
}

// OperationActor carries a verified actor and group claims from the request.
type OperationActor struct {
	Subject string
	Name    string
	Project string
	Groups  []string
}

func operationSubject(op store.SyncOperation) string {
	if op.Authorization != nil {
		return op.Authorization.Subject
	}
	return op.Actor
}

func (r *ApplicationReconciler) allowsPending(app spec.Application, op *store.SyncOperation) bool {
	if !r.Projects.Configured() {
		return true
	}
	action, valid := spec.OperationAction(op.Action)
	auth := op.Authorization
	return valid && auth != nil && auth.Subject != "" && auth.Project == app.Project && r.Projects.Allows(app.Project, action, auth.Groups)
}

// QueueSync records a request before the controller is notified, so a restart can
// resume it when the periodic application scan enqueues the key.
func (r *ApplicationReconciler) QueueSync(ctx context.Context, namespace, name, revision, configuration string, actor OperationActor) (*store.SyncOperation, error) {
	return r.queueSync(ctx, namespace, name, revision, configuration, actor, "sync")
}

// QueueRollback pins the application to a successfully deployed historical revision.
func (r *ApplicationReconciler) QueueRollback(ctx context.Context, namespace, name, revision, configuration string, actor OperationActor) (*store.SyncOperation, error) {
	return r.queueSync(ctx, namespace, name, revision, configuration, actor, "rollback")
}

// QueueTrack clears a rollback pin and syncs the currently configured source revision.
func (r *ApplicationReconciler) QueueTrack(ctx context.Context, namespace, name, revision, configuration string, actor OperationActor) (*store.SyncOperation, error) {
	return r.queueSync(ctx, namespace, name, revision, configuration, actor, "track")
}

func (r *ApplicationReconciler) queueSync(ctx context.Context, namespace, name, revision, configuration string, actor OperationActor, action string) (*store.SyncOperation, error) {
	if !fullRevision.MatchString(revision) {
		return nil, errors.New("sync requires a full Git commit ID")
	}
	if r.Store == nil || actor.Subject == "" {
		return nil, errors.New("sync requires an authenticated actor and status store")
	}
	if namespace == "" {
		namespace = "default"
	}
	defer r.lockApplication(namespace + "/" + name)()
	app, err := r.Apps.GetApplication(ctx, namespace, name)
	if err != nil {
		return nil, err
	}
	if app == nil {
		return nil, ErrApplicationMissing
	}
	app.ApplyDefaults()
	permission, _ := spec.OperationAction(action)
	if (actor.Project != "" && actor.Project != app.Project) ||
		r.Projects.ValidateApplication(*app) != nil || !r.Projects.Allows(app.Project, permission, actor.Groups) {
		return nil, ErrOperationDenied
	}
	if r.ConfigurationDigest(*app) != configuration {
		return nil, ErrSyncConflict
	}
	status, err := r.Store.GetStatus(ctx, app.Namespace, app.Name)
	if err != nil {
		return nil, err
	}
	if status == nil {
		status = &store.ApplicationStatus{Application: app.Name, Namespace: app.Namespace,
			Project: app.Project, ApplicationSet: app.ApplicationSet, RegionalDeployment: app.RegionalDeployment,
			DestinationNamespace: app.Destination.Namespace, DestinationRegion: app.Destination.Region}
	}
	if r.Projects.Configured() && !status.ProjectMatches(app.Project) {
		return nil, ErrOperationDenied
	}
	if action == "rollback" && !hasSuccessfulVersion(status.VersionHistory, revision) {
		return nil, errors.New("rollback revision is not in this application's successful version history")
	}
	if status.RolloutControl.Holds(revision) {
		return nil, ErrRolloutHeld
	}
	if status.PendingSync != nil {
		return nil, ErrSyncConflict
	}
	op := &store.SyncOperation{
		ID: rand.Text(), Action: action, Revision: revision, Configuration: configuration, Actor: actor.Name,
		Authorization: &store.OperationAuthorization{Subject: actor.Subject, Project: app.Project, Groups: slices.Clone(actor.Groups)},
		Region:        app.Destination.Region, Variables: slices.Sorted(maps.Keys(app.Source.Variables)),
		Phase: "Queued", RequestedAt: time.Now().UTC(),
	}
	status.PendingSync = op
	if err := r.Store.PutStatus(ctx, *status); err != nil {
		return nil, err
	}
	return op, nil
}

func hasSuccessfulVersion(history []store.ApplicationVersion, revision string) bool {
	for _, version := range history {
		if version.Revision == revision {
			return true
		}
	}
	return false
}

func advanceOperation(status *store.ApplicationStatus, op store.SyncOperation, report *PlanReport, failure error) {
	op.Phase = "Running"
	op.Message = status.Message
	if report != nil {
		waves := make(map[int]store.SyncWave)
		for _, recorded := range op.Waves {
			waves[recorded.Number] = recorded
		}
		current := make(map[int]store.SyncWave)
		for _, entry := range report.Entries {
			if entry.Pruned {
				continue
			}
			wave := current[entry.Wave]
			wave.Number = entry.Wave
			wave.Resources++
			if wave.Phase == "" {
				wave.Phase = "Succeeded"
			}
			if entry.Resource.Sync == store.SyncStatusOutOfSync ||
				entry.Resource.Health == store.HealthStatusDegraded {
				wave.Phase = "Blocked"
			}
			if report.waitingWave != nil && *report.waitingWave == entry.Wave && wave.Phase != "Blocked" {
				wave.Phase = "Waiting"
			}
			current[entry.Wave] = wave
		}
		maps.Copy(waves, current)
		op.Waves = nil
		for _, number := range slices.Sorted(maps.Keys(waves)) {
			op.Waves = append(op.Waves, waves[number])
		}
	}
	if failure != nil {
		op.Phase = "Failed"
		op.Message = failure.Error()
	} else if report != nil && !report.isWaiting() && report.SyncStatus == store.SyncStatusSynced {
		op.Phase = "Succeeded"
	}
	if op.Phase == "Running" {
		status.PendingSync = &op
		return
	}
	now := time.Now().UTC()
	finishOperation(status, op, now)
}

func finishOperation(status *store.ApplicationStatus, op store.SyncOperation, now time.Time) {
	if op.Action == "" {
		op.Action = "sync"
	}
	op.FinishedAt = &now
	op.Authorization = nil
	if op.Phase == "Succeeded" {
		switch op.Action {
		case "track":
			status.RevisionOverride = nil
		case "rollback":
			status.RevisionOverride = &store.RevisionOverride{Revision: op.Revision, Actor: op.Actor, UpdatedAt: now}
		}
	}
	status.PendingSync = nil
	status.SyncHistory = append([]store.SyncOperation{op}, status.SyncHistory...)
	if len(status.SyncHistory) > historyLimit {
		status.SyncHistory = status.SyncHistory[:historyLimit]
	}
}

func syncFailure(report *PlanReport) error {
	if report == nil || report.isWaiting() {
		return nil
	}
	if report.SyncStatus != store.SyncStatusSynced {
		return fmt.Errorf("deployment remains %s after apply; inspect the resource status", report.SyncStatus)
	}
	return nil
}

func (report *PlanReport) isWaiting() bool {
	return report.waitingWave != nil || report.waitingRollout != "" || report.waitingHook != ""
}
