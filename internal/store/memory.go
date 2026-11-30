package store

import (
	"context"
	"sort"
	"sync"
)

// MemoryStore is a thread-safe in-memory implementation of StatusStore for local
// development and testing.
type MemoryStore struct {
	mu       sync.RWMutex
	statuses map[string]ApplicationStatus
}

// NewMemoryStore creates a new in-memory StatusStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		statuses: make(map[string]ApplicationStatus),
	}
}

func appKey(namespace, appName string) string {
	if namespace == "" {
		namespace = "default"
	}
	return namespace + "/" + appName
}

// GetStatus returns the ApplicationStatus for namespace/appName, or (nil, nil) if not found.
func (m *MemoryStore) GetStatus(_ context.Context, namespace, appName string) (*ApplicationStatus, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	st, ok := m.statuses[appKey(namespace, appName)]
	if !ok {
		return nil, nil
	}
	copied := st.clone()
	return &copied, nil
}

// PutStatus stores an ApplicationStatus record.
func (m *MemoryStore) PutStatus(_ context.Context, status ApplicationStatus) error {
	if status.Namespace == "" {
		status.Namespace = "default"
	}
	if status.InventoryDigest == "" && len(status.ManagedResources) > 0 {
		status.InventoryDigest = ComputeInventoryDigest(status.ManagedResources)
	}
	copied := status.clone()

	m.mu.Lock()
	defer m.mu.Unlock()
	m.statuses[appKey(status.Namespace, status.Application)] = copied
	return nil
}

// ListStatuses returns all stored ApplicationStatus records sorted by namespace/application.
func (m *MemoryStore) ListStatuses(_ context.Context) ([]ApplicationStatus, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	out := make([]ApplicationStatus, 0, len(m.statuses))
	for _, st := range m.statuses {
		copied := st.clone()
		out = append(out, copied)
	}
	sort.Slice(out, func(i, j int) bool {
		return appKey(out[i].Namespace, out[i].Application) < appKey(out[j].Namespace, out[j].Application)
	})
	return out, nil
}

// DeleteStatus removes the ApplicationStatus for namespace/appName.
func (m *MemoryStore) DeleteStatus(_ context.Context, namespace, appName string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.statuses, appKey(namespace, appName))
	return nil
}
