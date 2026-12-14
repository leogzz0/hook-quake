// Package proxy receives webhooks from the provider, records them and passes
// them on for delivery to the app.
package proxy

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/leogzz0/hook-quake/internal/console"
	"github.com/leogzz0/hook-quake/internal/event"
	"github.com/leogzz0/hook-quake/internal/record"
)

// MaxBodyBytes caps the size of an accepted webhook body.
const MaxBodyBytes = 25 << 20

// Sink takes recorded events for delivery.
type Sink interface {
	Submit(e *event.Event)
}

// Proxy is the HTTP handler that providers send webhooks to.
//
// It answers the provider with 200 as soon as the event is recorded:
// hook-quake owns delivery and retries from then on, so the provider's own
// retries do not stack up with the simulated ones.
type Proxy struct {
	Run  *record.Run
	Sink Sink
	Log  *console.Printer
	Now  func() time.Time

	seq atomic.Int64
}

// New returns a Proxy that records into run and hands events to sink.
func New(run *record.Run, sink Sink, log *console.Printer) *Proxy {
	return &Proxy{Run: run, Sink: sink, Log: log, Now: time.Now}
}

// Received returns how many events have been accepted.
func (p *Proxy) Received() int { return int(p.seq.Load()) }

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

	p.Sink.Submit(e)
}
