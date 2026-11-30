package store

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"sync"
	"time"
)

// ObservableStatusStore notifies dashboard streams after meaningful status changes.
type ObservableStatusStore struct {
	StatusStore
	mu      sync.Mutex
	digests map[string][sha256.Size]byte
	changed chan struct{}
}

func NewObservableStatusStore(backend StatusStore) *ObservableStatusStore {
	return &ObservableStatusStore{StatusStore: backend, digests: make(map[string][sha256.Size]byte), changed: make(chan struct{})}
}

func (s *ObservableStatusStore) Changes() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.changed
}

func (s *ObservableStatusStore) PutStatus(ctx context.Context, status ApplicationStatus) error {
	if err := s.StatusStore.PutStatus(ctx, status); err != nil {
		return err
	}
	status.UpdatedAt = time.Time{}
	data, _ := json.Marshal(status)
	digest := sha256.Sum256(data)
	key := appKey(status.Namespace, status.Application)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.digests[key] != digest {
		s.digests[key] = digest
		close(s.changed)
		s.changed = make(chan struct{})
	}
	return nil
}

func (s *ObservableStatusStore) DeleteStatus(ctx context.Context, namespace, name string) error {
	if err := s.StatusStore.DeleteStatus(ctx, namespace, name); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.digests, appKey(namespace, name))
	close(s.changed)
	s.changed = make(chan struct{})
	return nil
}
