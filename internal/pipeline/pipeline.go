// Package pipeline applies faults to received events and delivers them:
//
//	receive → reorder window → duplicate / delay → deliver → retry on failure
package pipeline

import (
	"context"
	"sync"
	"time"

	"github.com/leogzz0/hook-quake/internal/console"
	"github.com/leogzz0/hook-quake/internal/deliver"
	"github.com/leogzz0/hook-quake/internal/event"
	"github.com/leogzz0/hook-quake/internal/fault"
	"github.com/leogzz0/hook-quake/internal/record"
	"github.com/leogzz0/hook-quake/internal/schedule"
)

// BatchStagger spaces out the events of one reorder batch, so they leave
// hook-quake in the shuffled order even though they are released together.
const BatchStagger = 10 * time.Millisecond

// Config is the pipeline's fault and retry settings.
type Config struct {
	Seed   int64
	Faults fault.Config
	// FaultsFor, if set, gives each event its own fault settings (scenario rules).
	FaultsFor     func(e *event.Event) fault.Config
	ReorderWindow time.Duration
	Retry         bool
	RetryOn       map[deliver.Outcome]bool // outcomes that trigger a retry
	Backoff       []time.Duration          // wait before retry 1, 2, …
}

// RetryOnNon2xx retries every outcome except 2xx, like most providers.
var RetryOnNon2xx = map[deliver.Outcome]bool{
	deliver.Outcome3xx: true, deliver.Outcome4xx: true, deliver.Outcome5xx: true,
	deliver.OutcomeTimeout: true, deliver.OutcomeError: true,
}

// DefaultBackoff is the retry schedule when none is given.
var DefaultBackoff = []time.Duration{5 * time.Second, 30 * time.Second, 2 * time.Minute}

// Deliverer sends one event once.
type Deliverer interface {
	Deliver(ctx context.Context, e *event.Event) deliver.Result
}

// Pipeline is safe for concurrent use.
type Pipeline struct {
	cfg     Config
	planner *fault.Planner
	sched   *schedule.Scheduler
	deliver Deliverer
	run     *record.Run
	log     *console.Printer
	start   time.Time

	ctx    context.Context
	cancel context.CancelFunc

	mu    sync.Mutex
	batch []*item
}

type item struct {
	e     *event.Event
	plan  fault.Plan
	total int // copies of this event in the run, for "copy n/total"
}

// New returns a Pipeline. The run's time offsets are measured from now on clock.
func New(cfg Config, clock schedule.Clock, d Deliverer, run *record.Run, log *console.Printer) *Pipeline {
	ctx, cancel := context.WithCancel(context.Background())
	return &Pipeline{
		cfg:     cfg,
		planner: fault.NewPlanner(cfg.Seed),
		sched:   schedule.New(clock),
		deliver: d,
		run:     run,
		log:     log,
		start:   clock.Now(),
		ctx:     ctx,
		cancel:  cancel,
	}
}

// Submit plans an event's deliveries and schedules them.
func (p *Pipeline) Submit(e *event.Event) {
	ident := p.planner.Identity(e.ID)
	cfg := p.cfg.Faults
	if p.cfg.FaultsFor != nil {
		cfg = p.cfg.FaultsFor(e)
	}
	plan := p.planner.Plan(ident, cfg)
	it := &item{e: e, plan: plan, total: len(plan.Copies)}

	if p.cfg.ReorderWindow <= 0 {
		p.release(it, 0, false)
		return
	}
	p.mu.Lock()
	p.batch = append(p.batch, it)
	first := len(p.batch) == 1
	p.mu.Unlock()
	if first {
		p.after(p.cfg.ReorderWindow, p.flush, p.cancelBatch)
	}
}

// flush releases the current reorder batch in a seeded shuffled order.
func (p *Pipeline) flush() {
	batch := p.takeBatch()
	idents := make([]string, len(batch))
	byIdent := make(map[string]*item, len(batch))
	arrival := make(map[string]int, len(batch))
	for i, it := range batch {
		idents[i] = it.plan.Identity
		byIdent[it.plan.Identity] = it
		arrival[it.plan.Identity] = i
	}
	for k, ident := range fault.Shuffle(p.cfg.Seed, idents) {
		p.release(byIdent[ident], time.Duration(k)*BatchStagger, arrival[ident] != k)
	}
}

// ReplayCopy is one recorded first-attempt delivery to send again.
type ReplayCopy struct {
	N         int           // copy number in the original run
	At        time.Duration // offset from the start of the run
	Delay     time.Duration // delay fault the original copy had, for the record
	Reordered bool          // whether the original copy was reordered
	Stale     bool          // whether the original copy was sent stale
}

// Replay schedules recorded deliveries of e at fixed offsets from the
// pipeline's start, skipping fault planning and the reorder window.
// total is the event's copy count in the original run. Retries still happen
// live, using the pipeline's retry settings.
func (p *Pipeline) Replay(e *event.Event, copies []ReplayCopy, total int) {
	it := &item{e: e, total: total}
	elapsed := p.sched.Clock().Now().Sub(p.start)
	for _, rc := range copies {
		c := fault.Copy{N: rc.N, At: rc.At, Delay: rc.Delay, Stale: rc.Stale}
		reordered := rc.Reordered
		p.after(max(rc.At-elapsed, 0),
			func() { p.attempt(it, c, 1, reordered) },
			func() { p.recordCancelled(it, c, 1, reordered) })
	}
}

// Wait blocks until nothing is scheduled or running.
func (p *Pipeline) Wait() { p.sched.Wait() }

func (p *Pipeline) cancelBatch() {
	for _, it := range p.takeBatch() {
		for _, c := range it.plan.Copies {
			p.recordCancelled(it, c, 1, false)
		}
	}
}

func (p *Pipeline) takeBatch() []*item {
	p.mu.Lock()
	defer p.mu.Unlock()
	b := p.batch
	p.batch = nil
	return b
}

// release schedules every planned copy of it, base after now.
func (p *Pipeline) release(it *item, base time.Duration, reordered bool) {
	for _, c := range it.plan.Copies {
		c := c
		p.after(base+c.At,
			func() { p.attempt(it, c, 1, reordered) },
			func() { p.recordCancelled(it, c, 1, reordered) })
	}
}

// attempt delivers one copy once and schedules a retry if needed.
func (p *Pipeline) attempt(it *item, c fault.Copy, n int, reordered bool) {
	sentAt := p.sched.Clock().Now()
	res := p.deliver.Deliver(p.ctx, it.e)

	d := p.delivery(it, c, n, reordered, sentAt)
	d.Status = res.Status
	d.Outcome = string(res.Outcome)
	d.LatencyMS = res.Latency.Milliseconds()
	if res.Err != nil {
		d.Error = res.Err.Error()
	}
	if err := p.run.AppendDelivery(d); err != nil {
		p.log.Errorf("record delivery %s: %v", it.e.ID, err)
	}
	p.log.Delivery(d)

	// A real provider signs each retry afresh; hook-quake can't, so a retry
	// of a stale copy would only fail the signature check again.
	if !c.Stale && p.shouldRetry(res, n) {
		p.after(p.cfg.Backoff[n-1],
			func() { p.attempt(it, c, n+1, reordered) },
			func() { p.recordCancelled(it, c, n+1, reordered) })
	}
}

func (p *Pipeline) shouldRetry(res deliver.Result, n int) bool {
	return p.cfg.Retry && n <= len(p.cfg.Backoff) && p.cfg.RetryOn[res.Outcome] && p.ctx.Err() == nil
}

func (p *Pipeline) delivery(it *item, c fault.Copy, n int, reordered bool, at time.Time) record.Delivery {
	d := record.Delivery{
		Seq: it.e.Seq, EventID: it.e.ID, Type: it.e.Type,
		Copy: c.N, Copies: it.total, Attempt: n,
		OffsetMS: at.Sub(p.start).Milliseconds(), SentAt: at,
	}
	if it.total > 1 {
		d.Faults = append(d.Faults, "duplicate")
	}
	if reordered {
		d.Faults = append(d.Faults, "reordered")
	}
	switch {
	case c.Stale:
		d.Faults = append(d.Faults, "stale")
		if c.Delay > 0 {
			d.DelayMS = c.Delay.Milliseconds()
		}
	case c.Delay > 0 && n == 1: // the delay applies to the first attempt only
		d.Faults = append(d.Faults, "delayed")
		d.DelayMS = c.Delay.Milliseconds()
	}
	return d
}

func (p *Pipeline) recordCancelled(it *item, c fault.Copy, n int, reordered bool) {
	d := p.delivery(it, c, n, reordered, p.sched.Clock().Now())
	d.Outcome = record.OutcomeCancelled
	if err := p.run.AppendDelivery(d); err != nil {
		p.log.Errorf("record delivery %s: %v", it.e.ID, err)
	}
}

// after schedules run, or calls cancel at once if the pipeline is stopped.
func (p *Pipeline) after(d time.Duration, run, cancel func()) {
	if !p.sched.After(d, run, cancel) {
		cancel()
	}
}

// Pending returns how many deliveries (or reorder flushes) are still scheduled.
func (p *Pipeline) Pending() int { return p.sched.Pending() }

// Stop cancels everything still scheduled and waits up to grace for
// deliveries in flight, then aborts them. It returns the number of
// scheduled jobs that were cancelled.
func (p *Pipeline) Stop(grace time.Duration) int {
	n := p.sched.Stop()
	done := make(chan struct{})
	go func() { p.sched.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(grace):
		p.cancel()
		<-done
	}
	p.cancel()
	return n
}
