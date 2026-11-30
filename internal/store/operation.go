package store

import "time"

// SyncOperation records a requested deployment of one exact Git revision.
type SyncOperation struct {
	ID            string                  `json:"id"`
	Action        string                  `json:"action,omitempty"`
	Revision      string                  `json:"revision"`
	Configuration string                  `json:"configuration"`
	Actor         string                  `json:"actor"`
	Authorization *OperationAuthorization `json:"authorization,omitempty"`
	Region        string                  `json:"region,omitempty"`
	Variables     []string                `json:"variable_names,omitempty"`
	Phase         string                  `json:"phase"`
	Message       string                  `json:"message,omitempty"`
	RequestedAt   time.Time               `json:"requested_at"`
	PausedFor     time.Duration           `json:"paused_for_ns,omitempty"`
	FinishedAt    *time.Time              `json:"finished_at,omitempty"`
	Waves         []SyncWave              `json:"waves,omitempty"`
}

// OperationAuthorization retains the claims needed to authorize a queued operation.
type OperationAuthorization struct {
	Subject string   `json:"subject"`
	Project string   `json:"project"`
	Groups  []string `json:"groups,omitempty"`
}

// ProjectMatches reports whether a stored status belongs to the named project.
func (s ApplicationStatus) ProjectMatches(project string) bool {
	return s.Project == project || (s.Project == "" && project == "default")
}

// WithoutAuthorization removes private claims from an API response.
func (s ApplicationStatus) WithoutAuthorization() ApplicationStatus {
	if s.PendingSync != nil {
		pending := *s.PendingSync
		pending.Authorization = nil
		s.PendingSync = &pending
	}
	for i, op := range s.SyncHistory {
		if op.Authorization != nil {
			s.SyncHistory = append([]SyncOperation(nil), s.SyncHistory...)
			for j := i; j < len(s.SyncHistory); j++ {
				s.SyncHistory[j].Authorization = nil
			}
			break
		}
	}
	return s
}

// AnonymousStatus removes deployment records from a public status response.
func (s ApplicationStatus) AnonymousStatus() ApplicationStatus {
	s.PendingSync = nil
	s.SyncHistory = nil
	s.VersionHistory = nil
	if s.RevisionOverride != nil {
		override := *s.RevisionOverride
		override.Actor = ""
		s.RevisionOverride = &override
	}
	if s.RolloutControl != nil {
		control := *s.RolloutControl
		control.Actor = ""
		s.RolloutControl = &control
	}
	return s
}

// ApplicationVersion records a revision that Tug successfully deployed.
type ApplicationVersion struct {
	Revision   string    `json:"revision"`
	Actor      string    `json:"actor"`
	Action     string    `json:"action"`
	DeployedAt time.Time `json:"deployed_at"`
}

// RevisionOverride pins an application to a historical revision until a user
// explicitly returns it to its configured source revision.
type RevisionOverride struct {
	Revision  string    `json:"revision"`
	Actor     string    `json:"actor"`
	UpdatedAt time.Time `json:"updated_at"`
}

// SyncWave describes the observed outcome of one wave in an operation.
type SyncWave struct {
	Number    int    `json:"number"`
	Resources int    `json:"resources"`
	Phase     string `json:"phase"`
}

func (s SyncOperation) clone() SyncOperation {
	s.Variables = append([]string(nil), s.Variables...)
	s.Waves = append([]SyncWave(nil), s.Waves...)
	if s.Authorization != nil {
		authorization := *s.Authorization
		authorization.Groups = append([]string(nil), authorization.Groups...)
		s.Authorization = &authorization
	}
	if s.FinishedAt != nil {
		finished := *s.FinishedAt
		s.FinishedAt = &finished
	}
	return s
}

func (s ApplicationStatus) clone() ApplicationStatus {
	s.ManagedResources = append([]ResourceRef(nil), s.ManagedResources...)
	s.OrphanedResources = append([]ResourceRef(nil), s.OrphanedResources...)
	s.SyncHistory = append([]SyncOperation(nil), s.SyncHistory...)
	s.VersionHistory = append([]ApplicationVersion(nil), s.VersionHistory...)
	for i := range s.SyncHistory {
		s.SyncHistory[i] = s.SyncHistory[i].clone()
	}
	if s.PendingSync != nil {
		pending := s.PendingSync.clone()
		s.PendingSync = &pending
	}
	if s.RolloutControl != nil {
		control := *s.RolloutControl
		s.RolloutControl = &control
	}
	if s.RevisionOverride != nil {
		override := *s.RevisionOverride
		s.RevisionOverride = &override
	}
	s.Hooks = append([]HookStatus(nil), s.Hooks...)
	return s
}

type RolloutControlState string

const (
	RolloutPaused    RolloutControlState = "Paused"
	RolloutCancelled RolloutControlState = "Cancelled"
)

// RolloutControl holds an application until resume or, for a cancellation, a
// different revision. It never requests changes to deployed workloads.
type RolloutControl struct {
	State     RolloutControlState `json:"state"`
	Revision  string              `json:"revision,omitempty"`
	Actor     string              `json:"actor"`
	UpdatedAt time.Time           `json:"updated_at"`
}

func (c *RolloutControl) Holds(revision string) bool {
	return c != nil && (c.State == RolloutPaused || c.State == RolloutCancelled && c.Revision == revision)
}

// HookStatus records the batch job and outcome of a deployment hook.
type HookStatus struct {
	Phase string `json:"phase"`
	Name  string `json:"name"`
	JobID string `json:"job_id"`
	State string `json:"state"`
}
