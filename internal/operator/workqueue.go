package operator

import (
	"math"
	"sync"
	"time"
)

// WorkQueue is a deduplicating, rate-limiting queue modeled after
// k8s.io/client-go/util/workqueue.
type WorkQueue interface {
	Add(item Key)
	AddAfter(item Key, duration time.Duration)
	AddRateLimited(item Key)
	Get() (item Key, shutdown bool)
	Done(item Key)
	Forget(item Key)
	NumRequeues(item Key) int
	Len() int
	ShutDown()
	ShuttingDown() bool
}

// RateLimiter calculates backoff durations for failed items.
type RateLimiter interface {
	When(item Key) time.Duration
	Forget(item Key)
	NumRequeues(item Key) int
}

// ExponentialFailureRateLimiter implements an exponential backoff per item.
type ExponentialFailureRateLimiter struct {
	mu        sync.Mutex
	failures  map[Key]int
	baseDelay time.Duration
	maxDelay  time.Duration
}

// NewExponentialFailureRateLimiter creates a rate limiter with baseDelay * 2^failures capped at maxDelay.
func NewExponentialFailureRateLimiter(baseDelay, maxDelay time.Duration) *ExponentialFailureRateLimiter {
	if baseDelay <= 0 {
		baseDelay = 50 * time.Millisecond
	}
	if maxDelay <= 0 {
		maxDelay = 5 * time.Minute
	}
	return &ExponentialFailureRateLimiter{
		failures:  make(map[Key]int),
		baseDelay: baseDelay,
		maxDelay:  maxDelay,
	}
}

// When returns the backoff duration for item and increments its failure count.
func (r *ExponentialFailureRateLimiter) When(item Key) time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()

	exp := r.failures[item]
	r.failures[item]++

	backoff := float64(r.baseDelay.Nanoseconds()) * math.Pow(2, float64(exp))
	if backoff > float64(r.maxDelay.Nanoseconds()) {
		return r.maxDelay
	}
	return time.Duration(backoff)
}

// NumRequeues returns how many times an item has been requeued due to failure.
func (r *ExponentialFailureRateLimiter) NumRequeues(item Key) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.failures[item]
}

// Forget resets the failure count for item.
func (r *ExponentialFailureRateLimiter) Forget(item Key) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.failures, item)
}

type workQueue struct {
	mu           sync.Mutex
	cond         *sync.Cond
	queue        []Key
	dirty        map[Key]struct{}
	processing   map[Key]struct{}
	shuttingDown bool
	limiter      RateLimiter
	stopCh       chan struct{}
}

// NewWorkQueue constructs a new deduplicating rate-limiting WorkQueue.
func NewWorkQueue(limiter RateLimiter) WorkQueue {
	if limiter == nil {
		limiter = NewExponentialFailureRateLimiter(50*time.Millisecond, 5*time.Minute)
	}
	wq := &workQueue{
		dirty:      make(map[Key]struct{}),
		processing: make(map[Key]struct{}),
		limiter:    limiter,
		stopCh:     make(chan struct{}),
	}
	wq.cond = sync.NewCond(&wq.mu)
	return wq
}

// Add marks item as dirty and enqueues it if not currently being processed.
func (q *workQueue) Add(item Key) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.shuttingDown {
		return
	}
	if _, exists := q.dirty[item]; exists {
		return
	}
	q.dirty[item] = struct{}{}
	if _, inFlight := q.processing[item]; inFlight {
		return
	}
	q.queue = append(q.queue, item)
	q.cond.Signal()
}

// AddAfter enqueues item after duration has elapsed.
func (q *workQueue) AddAfter(item Key, duration time.Duration) {
	if duration <= 0 {
		q.Add(item)
		return
	}
	q.mu.Lock()
	if q.shuttingDown {
		q.mu.Unlock()
		return
	}
	q.mu.Unlock()

	time.AfterFunc(duration, func() {
		select {
		case <-q.stopCh:
			return
		default:
			q.Add(item)
		}
	})
}

// AddRateLimited enqueues item after the duration computed by the RateLimiter.
func (q *workQueue) AddRateLimited(item Key) {
	q.AddAfter(item, q.limiter.When(item))
}

// Get blocks until an item is ready or the queue is shut down.
func (q *workQueue) Get() (item Key, shutdown bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	for len(q.queue) == 0 && !q.shuttingDown {
		q.cond.Wait()
	}
	if len(q.queue) == 0 {
		return Key{}, true
	}

	item = q.queue[0]
	q.queue[0] = Key{}
	q.queue = q.queue[1:]

	q.processing[item] = struct{}{}
	delete(q.dirty, item)

	return item, false
}

// Done marks item as finished processing. If it was re-added while processing,
// it is immediately re-queued.
func (q *workQueue) Done(item Key) {
	q.mu.Lock()
	defer q.mu.Unlock()

	delete(q.processing, item)
	if _, dirty := q.dirty[item]; dirty {
		q.queue = append(q.queue, item)
		q.cond.Signal()
	}
}

// Forget resets the rate limiter failure tracking for item.
func (q *workQueue) Forget(item Key) {
	q.limiter.Forget(item)
}

// NumRequeues returns the number of failure requeues for item.
func (q *workQueue) NumRequeues(item Key) int {
	return q.limiter.NumRequeues(item)
}

// Len returns the number of items waiting in the queue (not including in-flight items).
func (q *workQueue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.queue)
}

// ShutDown signals all waiting workers to exit once the queue is drained.
func (q *workQueue) ShutDown() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.shuttingDown {
		return
	}
	q.shuttingDown = true
	close(q.stopCh)
	q.cond.Broadcast()
}

// ShuttingDown returns true if ShutDown has been called.
func (q *workQueue) ShuttingDown() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.shuttingDown
}
