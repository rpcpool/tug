package store

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"time"
)

// AuditEvent records one authenticated action or its outcome. Audit events are
// append-only and stored separately from mutable ApplicationStatus records.
type AuditEvent struct {
	ID          string    `json:"id"`
	At          time.Time `json:"at"`
	Actor       string    `json:"actor"`
	ActorName   string    `json:"actor_name,omitempty"`
	Action      string    `json:"action"`
	Project     string    `json:"project,omitempty"`
	Target      string    `json:"target,omitempty"`
	Revision    string    `json:"revision,omitempty"`
	OperationID string    `json:"operation_id,omitempty"`
	Outcome     string    `json:"outcome"`
}

// AuditStore persists immutable audit events and returns them newest first.
// A non-zero before value is an exclusive timestamp cursor.
type AuditStore interface {
	AppendAudit(context.Context, AuditEvent) error
	ListAudit(context.Context, time.Time, int, func(AuditEvent) bool) ([]AuditEvent, error)
}

func normalizeAuditEvent(event AuditEvent) (AuditEvent, error) {
	if strings.TrimSpace(event.ID) == "" || strings.TrimSpace(event.Actor) == "" ||
		strings.TrimSpace(event.Action) == "" || strings.TrimSpace(event.Outcome) == "" || event.At.IsZero() {
		return AuditEvent{}, errors.New("audit event requires id, timestamp, actor, action, and outcome")
	}
	event.ID = strings.TrimSpace(event.ID)
	event.Actor = strings.TrimSpace(event.Actor)
	event.Action = strings.TrimSpace(event.Action)
	event.Outcome = strings.TrimSpace(event.Outcome)
	event.At = event.At.UTC().Round(0)
	return event, nil
}

func auditLimit(limit int) int {
	if limit <= 0 {
		return 100
	}
	if limit > 1000 {
		return 1000
	}
	return limit
}

func sortAuditEvents(events []AuditEvent, before time.Time, limit int, visible func(AuditEvent) bool) []AuditEvent {
	out := make([]AuditEvent, 0, len(events))
	for _, event := range events {
		if (!before.IsZero() && !event.At.Before(before)) || (visible != nil && !visible(event)) {
			continue
		}
		out = append(out, event)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].At.Equal(out[j].At) {
			return out[i].ID > out[j].ID
		}
		return out[i].At.After(out[j].At)
	})
	limit = auditLimit(limit)
	if len(out) > limit {
		out = out[:limit]
	}
	return out
}

// MemoryAuditStore is an append-only in-memory AuditStore for tests and local development.
type MemoryAuditStore struct {
	mu     sync.RWMutex
	events []AuditEvent
	ids    map[string]struct{}
}

func NewMemoryAuditStore() *MemoryAuditStore {
	return &MemoryAuditStore{ids: make(map[string]struct{})}
}

func (m *MemoryAuditStore) AppendAudit(_ context.Context, event AuditEvent) error {
	event, err := normalizeAuditEvent(event)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.ids[event.ID]; exists {
		return errors.New("audit event ID already exists")
	}
	if m.ids == nil {
		m.ids = make(map[string]struct{})
	}
	m.ids[event.ID] = struct{}{}
	m.events = append(m.events, event)
	return nil
}

func (m *MemoryAuditStore) ListAudit(_ context.Context, before time.Time, limit int, visible func(AuditEvent) bool) ([]AuditEvent, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return sortAuditEvents(m.events, before, limit, visible), nil
}
