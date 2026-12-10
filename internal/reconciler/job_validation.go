package reconciler

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/hashicorp/nomad/api"
	"github.com/rpcpool/triton/internal/admission"
	"github.com/rpcpool/triton/internal/spec"
)

// JobPolicy evaluates the exact desired job before it is submitted to Nomad.
type JobPolicy interface {
	EvaluateJob(ctx context.Context, input JobPolicyInput) ([]JobFinding, error)
}

type JobPolicyInput struct {
	Project   string
	Region    string
	Namespace string
	Job       *api.Job
}

// JobFinding is a policy denial. An evaluator error makes the check unavailable.
type JobFinding struct {
	Code    string
	Message string
}

// PlacementFinding describes a Nomad scheduler dry-run failure for a task group.
type PlacementFinding struct {
	TaskGroup          string
	Unplaced           int
	NodePool           string
	NodesInPool        int
	NodesEvaluated     int
	NodesFiltered      int
	NodesExhausted     int
	Constraints        map[string]int
	ExhaustedResources map[string]int
	ExhaustedQuotas    []string
}

func placementFindings(plan *api.JobPlanResponse) []PlacementFinding {
	if plan == nil {
		return nil
	}
	var findings []PlacementFinding
	for _, group := range slices.Sorted(maps.Keys(plan.FailedTGAllocs)) {
		metric := plan.FailedTGAllocs[group]
		finding := PlacementFinding{TaskGroup: group, Unplaced: 1}
		if metric != nil {
			finding.Unplaced += metric.CoalescedFailures
			finding.NodePool = metric.NodePool
			finding.NodesInPool = metric.NodesInPool
			finding.NodesEvaluated = metric.NodesEvaluated
			finding.NodesFiltered = metric.NodesFiltered
			finding.NodesExhausted = metric.NodesExhausted
			finding.Constraints = maps.Clone(metric.ConstraintFiltered)
			finding.ExhaustedResources = maps.Clone(metric.DimensionExhausted)
			finding.ExhaustedQuotas = slices.Clone(metric.QuotaExhausted)
		}
		findings = append(findings, finding)
	}
	return findings
}

func (f PlacementFinding) Summary() string {
	pieces := []string{fmt.Sprintf("%s: %d unplaced allocations", f.TaskGroup, f.Unplaced)}
	if f.NodePool != "" {
		pieces = append(pieces, fmt.Sprintf("node pool %s (%d nodes)", f.NodePool, f.NodesInPool))
	}
	if f.NodesFiltered > 0 || f.NodesExhausted > 0 {
		pieces = append(pieces, fmt.Sprintf("%d nodes evaluated, %d filtered, %d exhausted", f.NodesEvaluated, f.NodesFiltered, f.NodesExhausted))
	}
	for _, name := range slices.Sorted(maps.Keys(f.Constraints)) {
		pieces = append(pieces, fmt.Sprintf("constraint %s filtered %d", name, f.Constraints[name]))
	}
	for _, name := range slices.Sorted(maps.Keys(f.ExhaustedResources)) {
		pieces = append(pieces, fmt.Sprintf("%s exhausted on %d nodes", name, f.ExhaustedResources[name]))
	}
	if len(f.ExhaustedQuotas) > 0 {
		pieces = append(pieces, "exhausted quotas: "+strings.Join(f.ExhaustedQuotas, ", "))
	}
	return strings.Join(pieces, "; ")
}

func (r *ApplicationReconciler) jobPlanRequired(app spec.Application) bool {
	return r.JobPolicy != nil || r.Projects.RequiresPlacement(app)
}

type jobImageVerifier func(context.Context, admission.Context, *api.Job) error

// checkJob only runs for prospective registrations. An unchanged job may have
// historical scheduler failures that are unrelated to this deployment.
func (r *ApplicationReconciler) checkJob(ctx context.Context, app spec.Application, entry *DiffEntry, job *api.Job, plan *api.JobPlanResponse, verifyImages jobImageVerifier) {
	requirePlacement := r.Projects.RequiresPlacement(app)
	if plan == nil && r.jobPlanRequired(app) {
		entry.Blocked = true
		entry.ValidationMessage = "Nomad did not return a job plan"
		return
	}
	entry.Placement = placementFindings(plan)
	if requirePlacement && len(entry.Placement) > 0 {
		entry.Blocked = true
		entry.ValidationMessage = "Project requires a feasible Nomad placement"
	}
	if verifyImages != nil {
		target := admission.Context{Project: app.Project, Namespace: entry.Resource.Namespace}
		// Match the declared hook ID before Tug assigns a per-run Nomad ID.
		admitted := *job
		admitted.ID = &entry.Resource.Name
		if err := verifyImages(ctx, target, &admitted); err != nil {
			entry.Blocked = true
			entry.ValidationMessage = err.Error()
			return
		}
	}
	if r.JobPolicy == nil {
		return
	}
	app.ApplyDefaults()
	input := JobPolicyInput{
		Project:   app.Project,
		Region:    app.Destination.Region,
		Namespace: entry.Resource.Namespace,
		Job:       job,
	}
	findings, err := r.JobPolicy.EvaluateJob(ctx, input)
	if err != nil {
		entry.Blocked = true
		entry.ValidationMessage = "Job policy check unavailable"
		return
	}
	entry.PolicyFindings = findings
	if len(findings) > 0 {
		entry.Blocked = true
	}
}

func (e DiffEntry) validationError() error {
	if !e.Blocked {
		return nil
	}
	var reasons []string
	if e.ValidationMessage != "" {
		reasons = append(reasons, e.ValidationMessage)
	}
	if len(e.PolicyFindings) > 0 {
		reasons = append(reasons, "Job policy denied registration")
	}
	return fmt.Errorf("job checks blocked %s/%s: %s", e.Resource.Namespace, e.Resource.Name, strings.Join(reasons, "; "))
}

func (r PlanReport) HasBlockingJobChecks() bool {
	return slices.ContainsFunc(r.Entries, func(entry DiffEntry) bool { return entry.Blocked })
}
