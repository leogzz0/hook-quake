// Package schedule runs delayed work on a clock that tests can control.
package schedule

import (
	"sort"
	"sync"
	"time"
)

// Clock is the time source for scheduled work.
type Clock interface {
	Now() time.Time
	AfterFunc(d time.Duration, f func()) Timer
}

// Timer is a pending call. Stop reports whether it prevented the call.
type Timer interface {
	Stop() bool
}

// RealClock uses the system clock.
type RealClock struct{}

func (RealClock) Now() time.Time { return time.Now() }

func (RealClock) AfterFunc(d time.Duration, f func()) Timer { return time.AfterFunc(d, f) }

// Scheduler runs jobs after a delay and can cancel everything still pending.
type Scheduler struct {
	clock Clock

	mu      sync.Mutex
	nextID  int
	pending map[int]pendingJob
	stopped bool
	running sync.WaitGroup
}

type pendingJob struct {
	timer    Timer
	onCancel func()
}

// New returns a Scheduler on clock.
func New(clock Clock) *Scheduler {
	return &Scheduler{clock: clock, pending: map[int]pendingJob{}}
}

// Clock returns the scheduler's clock.
func (s *Scheduler) Clock() Clock { return s.clock }

// After runs run after d. If the scheduler is stopped before then, onCancel
// runs instead (onCancel may be nil). After returns false if the scheduler
// is already stopped; then neither function runs.
func (s *Scheduler) After(d time.Duration, run, onCancel func()) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return false
	}
	id := s.nextID
	s.nextID++
	s.running.Add(1)
	timer := s.clock.AfterFunc(d, func() {
		s.mu.Lock()
		_, ok := s.pending[id]
		delete(s.pending, id)
		s.mu.Unlock()
		if !ok {
			return // cancelled; Stop already released it
		}
		defer s.running.Done()
		run()
	})
	s.pending[id] = pendingJob{timer: timer, onCancel: onCancel}
	return true
}

// Pending returns the number of jobs that have not started.
func (s *Scheduler) Pending() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.pending)
}

// Stop cancels every job that has not started, runs their onCancel
// callbacks in the order they were scheduled, and returns how many were
// cancelled. Jobs already running are not interrupted; use Wait for them.
func (s *Scheduler) Stop() int {
	s.mu.Lock()
	s.stopped = true
	ids := make([]int, 0, len(s.pending))
	for id := range s.pending {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	jobs := make([]pendingJob, 0, len(ids))
	for _, id := range ids {
		j := s.pending[id]
		j.timer.Stop()
		jobs = append(jobs, j)
		delete(s.pending, id)
	}
	s.mu.Unlock()

	for _, j := range jobs {
		if j.onCancel != nil {
			j.onCancel()
		}
		s.running.Done()
	}
	return len(jobs)
}

// Wait blocks until every job has run or been cancelled, including jobs
// scheduled by other jobs while waiting.
func (s *Scheduler) Wait() { s.running.Wait() }
