// Package proxy receives webhooks from the provider, records them and passes
// them on for delivery to the app.
package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leogzz0/hook-quake/internal/deliver"
	"github.com/leogzz0/hook-quake/internal/event"
	"github.com/leogzz0/hook-quake/internal/record"
)

// MaxBodyBytes caps the size of an accepted webhook body.
const MaxBodyBytes = 25 << 20

// Proxy is the HTTP handler that providers send webhooks to.
//
// It answers the provider with 200 as soon as the event is recorded:
// hook-quake owns delivery and retries from then on, so the provider's own
// retries do not stack up with the simulated ones.
type Proxy struct {
	Run       *record.Run
	Deliverer *deliver.Deliverer
	Log       *Printer
	Now       func() time.Time

	start time.Time
	seq   atomic.Int64
	wg    sync.WaitGroup
	ctx   context.Context
	stop  context.CancelFunc
}

// New returns a Proxy that records into run and delivers with d.
func New(run *record.Run, d *deliver.Deliverer, log *Printer) *Proxy {
	ctx, stop := context.WithCancel(context.Background())
	return &Proxy{Run: run, Deliverer: d, Log: log, Now: time.Now, start: time.Now(), ctx: ctx, stop: stop}
}

// ServeHTTP accepts one webhook.
func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Health checks and browser visits are not webhooks: answer, don't record.
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		fmt.Fprintln(w, "hook-quake is running; send webhooks here with POST")
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxBodyBytes))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			http.Error(w, "hook-quake: body too large", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "hook-quake: could not read body", http.StatusBadRequest)
		return
	}

	seq := int(p.seq.Add(1))
	e := event.New(seq, p.Now(), r.Method, r.URL.RequestURI(), r.Header, body)
	if err := p.Run.SaveEvent(e); err != nil {
		p.Log.Errorf("record event %s: %v", e.ID, err)
		http.Error(w, "hook-quake: could not record event", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	fmt.Fprintln(w, `{"received":true,"by":"hook-quake"}`)

	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		p.deliver(e)
	}()
}

// deliver sends one copy of e once. Faults and retries arrive in later milestones.
func (p *Proxy) deliver(e *event.Event) {
	offset := p.Now().Sub(p.start)
	sentAt := p.Now()
	res := p.Deliverer.Deliver(p.ctx, e)
	d := record.Delivery{
		Seq: e.Seq, EventID: e.ID, Type: e.Type,
		Copy: 1, Copies: 1, Attempt: 1,
		OffsetMS: offset.Milliseconds(), SentAt: sentAt,
		Status: res.Status, Outcome: string(res.Outcome), LatencyMS: res.Latency.Milliseconds(),
	}
	if res.Err != nil {
		d.Error = res.Err.Error()
	}
	if err := p.Run.AppendDelivery(d); err != nil {
		p.Log.Errorf("record delivery %s: %v", e.ID, err)
	}
	p.Log.Delivery(d)
}

// Drain waits for in-flight deliveries, up to timeout, then cancels the rest.
func (p *Proxy) Drain(timeout time.Duration) {
	done := make(chan struct{})
	go func() { p.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(timeout):
		p.stop()
		<-done
	}
	p.stop()
}
