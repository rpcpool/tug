package operator

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/hashicorp/nomad/api"
)

// Source produces reconciliation Keys and pushes them into a WorkQueue.
// Start blocks until ctx is cancelled or a fatal error occurs.
type Source interface {
	Start(ctx context.Context, queue WorkQueue) error
}

// SourceFunc adapts a function to the Source interface.
type SourceFunc func(ctx context.Context, queue WorkQueue) error

// Start implements Source.
func (f SourceFunc) Start(ctx context.Context, queue WorkQueue) error {
	return f(ctx, queue)
}

// ChannelSource reads Keys from a Go channel and enqueues them.
type ChannelSource struct {
	Ch <-chan Key
}

// NewChannelSource returns a ChannelSource reading from ch.
func NewChannelSource(ch <-chan Key) *ChannelSource {
	return &ChannelSource{Ch: ch}
}

// Start drains Ch into queue until ctx is cancelled or Ch is closed.
func (s *ChannelSource) Start(ctx context.Context, queue WorkQueue) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case key, ok := <-s.Ch:
			if !ok {
				return nil
			}
			queue.Add(key)
		}
	}
}

// PeriodicSource triggers reconciliation of a set of keys on a regular interval.
type PeriodicSource struct {
	Interval  time.Duration
	KeysFunc  func(ctx context.Context) ([]Key, error)
	Immediate bool
	Logger    *slog.Logger
}

// NewPeriodicSource creates a PeriodicSource that calls keysFn every interval.
func NewPeriodicSource(interval time.Duration, keysFn func(ctx context.Context) ([]Key, error)) *PeriodicSource {
	return &PeriodicSource{
		Interval:  interval,
		KeysFunc:  keysFn,
		Immediate: true,
	}
}

// Start runs the periodic loop until ctx is cancelled.
func (s *PeriodicSource) Start(ctx context.Context, queue WorkQueue) error {
	enqueueAll := func() {
		if s.KeysFunc == nil {
			return
		}
		keys, err := s.KeysFunc(ctx)
		if err != nil {
			if s.Logger != nil {
				s.Logger.Warn("periodic source failed to list keys", "error", err)
			}
			return
		}
		for _, k := range keys {
			queue.Add(k)
		}
	}

	if s.Immediate {
		enqueueAll()
	}

	if s.Interval <= 0 {
		<-ctx.Done()
		return nil
	}

	ticker := time.NewTicker(s.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			enqueueAll()
		}
	}
}

// EventMapper maps an event and its stream scope to reconciliation keys.
type EventMapper func(ev api.Event, streamNamespace, streamRegion string) []Key

// EventStreamProvider abstracts Nomad's EventStream.Stream method for testability.
type EventStreamProvider interface {
	Stream(ctx context.Context, topics map[api.Topic][]string, index uint64, q *api.QueryOptions) (<-chan *api.Events, error)
}

// NomadEventSource connects to Nomad's /v1/event/stream endpoint, tracks the
// high-watermark Index for seamless resumption across reconnects, and maps
// Nomad events to reconciliation Keys.
type NomadEventSource struct {
	Provider    EventStreamProvider
	Topics      map[api.Topic][]string
	Namespace   string
	Region      string
	Mapper      EventMapper
	Logger      *slog.Logger
	BaseBackoff time.Duration
	MaxBackoff  time.Duration

	mu        sync.RWMutex
	lastIndex uint64
}

// NewNomadEventSource constructs a NomadEventSource using a Nomad *api.Client.
func NewNomadEventSource(client *api.Client, topics map[api.Topic][]string, mapper EventMapper) *NomadEventSource {
	var provider EventStreamProvider
	if client != nil {
		provider = client.EventStream()
	}
	if len(topics) == 0 {
		topics = map[api.Topic][]string{
			api.TopicJob:        {"*"},
			api.TopicDeployment: {"*"},
			api.TopicAllocation: {"*"},
			api.TopicEvaluation: {"*"},
		}
	}
	if mapper == nil {
		mapper = DefaultNomadEventMapper
	}
	return &NomadEventSource{
		Provider:    provider,
		Topics:      topics,
		Namespace:   "*",
		Mapper:      mapper,
		BaseBackoff: 100 * time.Millisecond,
		MaxBackoff:  30 * time.Second,
	}
}

// LastIndex returns the highest event stream index processed so far.
func (s *NomadEventSource) LastIndex() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lastIndex
}

// SetInitialIndex sets the starting index before Start is called.
func (s *NomadEventSource) SetInitialIndex(idx uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastIndex = idx
}

// Start connects to the Nomad event stream and reconnects with exponential
// backoff until ctx is cancelled.
func (s *NomadEventSource) Start(ctx context.Context, queue WorkQueue) error {
	if s.Provider == nil {
		<-ctx.Done()
		return nil
	}

	mapper := s.Mapper
	if mapper == nil {
		mapper = DefaultNomadEventMapper
	}
	baseBackoff := s.BaseBackoff
	if baseBackoff <= 0 {
		baseBackoff = 100 * time.Millisecond
	}
	maxBackoff := s.MaxBackoff
	if maxBackoff <= 0 {
		maxBackoff = 30 * time.Second
	}

	backoff := baseBackoff

	for {
		if ctx.Err() != nil {
			return nil
		}

		idx := s.LastIndex()
		ns := s.Namespace
		if ns == "" {
			ns = "*"
		}
		q := &api.QueryOptions{Namespace: ns, Region: s.Region}

		streamCtx, cancel := context.WithCancel(ctx)
		eventsCh, err := s.Provider.Stream(streamCtx, s.Topics, idx, q)
		if err != nil {
			cancel()
			if ctx.Err() != nil {
				return nil
			}
			if s.Logger != nil {
				s.Logger.Warn("failed to open nomad event stream; retrying", "index", idx, "backoff", backoff, "error", err)
			}
			if !sleepContext(ctx, backoff) {
				return nil
			}
			backoff = minDuration(backoff*2, maxBackoff)
			continue
		}

		// Connected successfully; stream until closed or error.
		receivedAny := false
	streamLoop:
		for {
			select {
			case <-ctx.Done():
				cancel()
				return nil
			case events, ok := <-eventsCh:
				if !ok {
					break streamLoop
				}
				if events == nil {
					continue
				}
				if events.Err != nil {
					if s.Logger != nil && ctx.Err() == nil {
						s.Logger.Warn("nomad event stream error; reconnecting", "index", s.LastIndex(), "error", events.Err)
					}
					break streamLoop
				}
				receivedAny = true
				backoff = baseBackoff
				if events.Index > s.LastIndex() {
					s.mu.Lock()
					if events.Index > s.lastIndex {
						s.lastIndex = events.Index
					}
					s.mu.Unlock()
				}
				for _, ev := range events.Events {
					if ev.Index > s.LastIndex() {
						s.mu.Lock()
						if ev.Index > s.lastIndex {
							s.lastIndex = ev.Index
						}
						s.mu.Unlock()
					}
					for _, key := range mapper(ev, ns, s.Region) {
						if key.Name != "" {
							queue.Add(key)
						}
					}
				}
			}
		}
		cancel()

		if ctx.Err() != nil {
			return nil
		}
		if receivedAny {
			backoff = baseBackoff
		}
		if !sleepContext(ctx, backoff) {
			return nil
		}
		backoff = minDuration(backoff*2, maxBackoff)
	}
}

// DefaultNomadEventMapper uses the stream namespace when a payload omits it.
func DefaultNomadEventMapper(ev api.Event, streamNamespace, streamRegion string) []Key {
	scoped := streamNamespace != "" && streamNamespace != "*"
	jobKey := func(namespace, name string) []Key {
		if name == "" {
			return nil
		}
		if namespace == "" {
			if scoped {
				namespace = streamNamespace
			} else if streamRegion != "" {
				return nil
			} else {
				namespace = DefaultNamespace
			}
		}
		if scoped && namespace != streamNamespace {
			return nil
		}
		return []Key{{Kind: string(api.TopicJob), Region: streamRegion, Namespace: namespace, Name: name}}
	}
	switch ev.Topic {
	case api.TopicJob:
		job, err := ev.Job()
		if err == nil && job != nil && job.ID != nil {
			namespace := ""
			if job.Namespace != nil {
				namespace = *job.Namespace
			}
			return jobKey(namespace, *job.ID)
		}
		if ev.Key != "" {
			return jobKey("", ev.Key)
		}
	case api.TopicAllocation:
		alloc, err := ev.Allocation()
		if err == nil && alloc != nil && alloc.JobID != "" {
			return jobKey(alloc.Namespace, alloc.JobID)
		}
	case api.TopicDeployment:
		deploy, err := ev.Deployment()
		if err == nil && deploy != nil && deploy.JobID != "" {
			return jobKey(deploy.Namespace, deploy.JobID)
		}
	case api.TopicEvaluation:
		eval, err := ev.Evaluation()
		if err == nil && eval != nil && eval.JobID != "" {
			return jobKey(eval.Namespace, eval.JobID)
		}
	case api.TopicNode:
		node, err := ev.Node()
		if err == nil && node != nil && node.ID != "" {
			return []Key{{Kind: string(api.TopicNode), Namespace: "", Name: node.ID}}
		}
	}

	if ev.Key != "" {
		return []Key{{Kind: string(ev.Topic), Namespace: DefaultNamespace, Name: ev.Key}}
	}
	return nil
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}
