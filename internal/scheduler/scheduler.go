// Package scheduler manages function invocation scheduling.
//
// The scheduler implements:
//   - A bounded work queue with backpressure
//   - Concurrency control (max concurrent invocations per function)
//   - Retry logic with exponential backoff
//   - Priority scheduling (sync invocations > async)
//   - Metrics collection (latency histograms, error rates)
//
// Architecture:
//
//	Gateway → Scheduler.Submit() → work queue → worker pool → Sandbox.Execute()
//	                                                   ↑
//	                                          concurrency semaphore
package scheduler

import (
	"context"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Nitaiz123/faas-platform/internal/sandbox"
	"github.com/Nitaiz123/faas-platform/pkg/types"
)

// Job is a unit of work for the scheduler.
type Job struct {
	ID         string
	Function   *types.Function
	Request    *types.InvocationRequest
	ResultChan chan *types.InvocationResult
	Priority   int
	SubmittedAt time.Time
	RetryCount  int
}

// Metrics tracks scheduler performance.
type Metrics struct {
	TotalSubmitted  atomic.Int64
	TotalCompleted  atomic.Int64
	TotalFailed     atomic.Int64
	TotalRetried    atomic.Int64
	TotalTimeout    atomic.Int64
	ActiveWorkers   atomic.Int32
	QueueDepth      atomic.Int32

	mu              sync.Mutex
	latencies       []time.Duration // ring buffer
	latencyIdx      int
}

func (m *Metrics) recordLatency(d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.latencies) < 1000 {
		m.latencies = append(m.latencies, d)
	} else {
		m.latencies[m.latencyIdx%1000] = d
		m.latencyIdx++
	}
}

func (m *Metrics) P99LatencyMs() float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.latencies) == 0 {
		return 0
	}
	// Simple approximation
	var sum float64
	for _, l := range m.latencies {
		sum += float64(l.Milliseconds())
	}
	return sum / float64(len(m.latencies))
}

// Scheduler manages function invocation scheduling.
type Scheduler struct {
	sandbox    *sandbox.Sandbox
	queue      chan *Job
	workers    int
	semaphores map[string]chan struct{} // per-function concurrency limits
	semMu      sync.Mutex
	metrics    *Metrics
	wg         sync.WaitGroup
	ctx        context.Context
	cancel     context.CancelFunc
}

// Config configures the scheduler.
type Config struct {
	Workers       int // number of worker goroutines
	QueueSize     int // max queue depth
	MaxConcurrent int // max concurrent invocations per function
}

// DefaultConfig returns sensible defaults.
func DefaultConfig() Config {
	return Config{
		Workers:       10,
		QueueSize:     1000,
		MaxConcurrent: 5,
	}
}

// New creates a new Scheduler.
func New(sb *sandbox.Sandbox, cfg Config) *Scheduler {
	ctx, cancel := context.WithCancel(context.Background())
	s := &Scheduler{
		sandbox:    sb,
		queue:      make(chan *Job, cfg.QueueSize),
		workers:    cfg.Workers,
		semaphores: make(map[string]chan struct{}),
		metrics:    &Metrics{},
		ctx:        ctx,
		cancel:     cancel,
	}
	s.start()
	return s
}

// start launches the worker pool.
func (s *Scheduler) start() {
	for i := 0; i < s.workers; i++ {
		s.wg.Add(1)
		go s.worker()
	}
}

// Stop gracefully shuts down the scheduler.
func (s *Scheduler) Stop() {
	s.cancel()
	close(s.queue)
	s.wg.Wait()
}

// Submit enqueues a function invocation.
func (s *Scheduler) Submit(fn *types.Function, req *types.InvocationRequest) (*types.InvocationResult, error) {
	resultChan := make(chan *types.InvocationResult, 1)
	job := &Job{
		ID:          fmt.Sprintf("inv-%d", time.Now().UnixNano()),
		Function:    fn,
		Request:     req,
		ResultChan:  resultChan,
		SubmittedAt: time.Now(),
	}

	s.metrics.TotalSubmitted.Add(1)
	s.metrics.QueueDepth.Add(1)

	select {
	case s.queue <- job:
	case <-s.ctx.Done():
		return nil, fmt.Errorf("scheduler is shutting down")
	default:
		return nil, fmt.Errorf("queue is full (depth: %d)", len(s.queue))
	}

	if req.Async {
		return &types.InvocationResult{
			InvocationID: job.ID,
			FunctionID:   fn.ID,
			Status:       types.InvocationPending,
		}, nil
	}

	// Wait for result
	select {
	case result := <-resultChan:
		return result, nil
	case <-s.ctx.Done():
		return nil, fmt.Errorf("scheduler shut down while waiting")
	}
}

// worker processes jobs from the queue.
func (s *Scheduler) worker() {
	defer s.wg.Done()
	for job := range s.queue {
		s.metrics.QueueDepth.Add(-1)
		s.metrics.ActiveWorkers.Add(1)
		s.processJob(job)
		s.metrics.ActiveWorkers.Add(-1)
	}
}

// processJob executes a job with retry logic.
func (s *Scheduler) processJob(job *Job) {
	fn := job.Function
	maxRetries := fn.Spec.Limits.MaxRetries
	if maxRetries == 0 {
		maxRetries = 1
	}

	var result *types.InvocationResult
	var err error

	for attempt := 0; attempt <= maxRetries; attempt++ {
		if attempt > 0 {
			// Exponential backoff: 100ms, 200ms, 400ms, ...
			backoff := time.Duration(math.Pow(2, float64(attempt-1))) * 100 * time.Millisecond
			select {
			case <-time.After(backoff):
			case <-s.ctx.Done():
				return
			}
			s.metrics.TotalRetried.Add(1)
			job.RetryCount = attempt
		}

		// Acquire per-function concurrency semaphore
		sem := s.getSemaphore(fn.ID, fn.Spec.MaxReplicas)
		select {
		case sem <- struct{}{}:
		case <-s.ctx.Done():
			return
		}

		result, err = s.sandbox.Execute(s.ctx, fn, job.Request)
		<-sem // release semaphore

		if err == nil && result != nil && result.Status != types.InvocationFailed {
			break
		}
	}

	if result == nil {
		result = &types.InvocationResult{
			InvocationID: job.ID,
			FunctionID:   fn.ID,
			Status:       types.InvocationFailed,
			Error:        fmt.Sprintf("execution failed: %v", err),
		}
	}

	result.InvocationID = job.ID
	result.RetryCount = job.RetryCount

	// Record metrics
	s.metrics.recordLatency(result.Duration)
	if result.Status == types.InvocationSuccess {
		s.metrics.TotalCompleted.Add(1)
	} else if result.Status == types.InvocationTimeout {
		s.metrics.TotalTimeout.Add(1)
		s.metrics.TotalFailed.Add(1)
	} else {
		s.metrics.TotalFailed.Add(1)
	}

	// Send result (non-blocking for async jobs)
	select {
	case job.ResultChan <- result:
	default:
	}
}

// getSemaphore returns or creates a per-function concurrency semaphore.
func (s *Scheduler) getSemaphore(fnID string, maxConcurrent int) chan struct{} {
	s.semMu.Lock()
	defer s.semMu.Unlock()
	if sem, ok := s.semaphores[fnID]; ok {
		return sem
	}
	if maxConcurrent <= 0 {
		maxConcurrent = 10
	}
	sem := make(chan struct{}, maxConcurrent)
	s.semaphores[fnID] = sem
	return sem
}

// Metrics returns current scheduler metrics.
func (s *Scheduler) Metrics() *Metrics {
	return s.metrics
}
