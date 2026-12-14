// Package deliver sends recorded webhook requests to the app, unchanged.
package deliver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/textproto"
	neturl "net/url"
	"strings"
	"time"

	"github.com/leogzz0/hook-quake/internal/event"
)

// Outcome classifies an app response.
type Outcome string

const (
	Outcome2xx     Outcome = "2xx"
	Outcome3xx     Outcome = "3xx"
	Outcome4xx     Outcome = "4xx"
	Outcome5xx     Outcome = "5xx"
	OutcomeTimeout Outcome = "timeout"
	OutcomeError   Outcome = "error" // connection refused, DNS failure, …
)

// Result is what happened on one delivery attempt.
type Result struct {
	Status  int           // HTTP status, 0 if no response
	Outcome Outcome       // classification of Status or the failure
	Latency time.Duration // time from send to response headers (or failure)
	Err     error         // set for timeout and error outcomes
}

// OK reports whether the app accepted the delivery (any 2xx).
func (r Result) OK() bool { return r.Outcome == Outcome2xx }

// Deliverer posts events to the app's webhook URL.
type Deliverer struct {
	URL     string
	Timeout time.Duration
	Client  *http.Client
}

// New returns a Deliverer for url with the given per-attempt timeout.
func New(url string, timeout time.Duration) *Deliverer {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	// Never add Accept-Encoding on our own: the app must see the provider's headers.
	tr.DisableCompression = true
	return &Deliverer{
		URL:     url,
		Timeout: timeout,
		Client: &http.Client{
			Transport: tr,
			// Providers don't follow redirects; report them as 3xx instead.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

// Deliver sends e to the app once. It never retries.
func (d *Deliverer) Deliver(ctx context.Context, e *event.Event) Result {
	if d.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, d.Timeout)
		defer cancel()
	}
	req, err := BuildRequest(ctx, d.URL, e)
	if err != nil {
		return Result{Outcome: OutcomeError, Err: err}
	}

	start := time.Now()
	resp, err := d.Client.Do(req)
	latency := time.Since(start)
	if err != nil {
		// Drop the `Post "<url>": ` prefix; the URL is the same on every line.
		var ue *neturl.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		if isTimeout(ctx, err) {
			return Result{Outcome: OutcomeTimeout, Latency: latency, Err: err}
		}
		return Result{Outcome: OutcomeError, Latency: latency, Err: err}
	}
	// Drain a little so the connection can be reused; the body itself is not recorded.
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	resp.Body.Close()
	return Result{Status: resp.StatusCode, Outcome: Classify(resp.StatusCode), Latency: latency}
}

// BuildRequest makes the outgoing request: the event's method, body and
// end-to-end headers, sent to url. Hop-by-hop headers are dropped, as any
// HTTP proxy must; Host and Content-Length are set for the new connection.
func BuildRequest(ctx context.Context, url string, e *event.Event) (*http.Request, error) {
	method := e.Method
	if method == "" {
		method = http.MethodPost
	}
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(e.Body))
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	req.Header = endToEnd(e.Header)
	if _, ok := req.Header["User-Agent"]; !ok {
		// An empty value stops Go from adding its own User-Agent.
		req.Header["User-Agent"] = []string{""}
	}
	return req, nil
}

// hopByHop are the headers defined by RFC 9110 §7.6.1 as connection-specific.
var hopByHop = []string{
	"Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate",
	"Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade",
}

func endToEnd(h http.Header) http.Header {
	out := h.Clone()
	if out == nil {
		out = http.Header{}
	}
	for _, v := range h.Values("Connection") {
		for _, name := range strings.Split(v, ",") {
			if name = strings.TrimSpace(name); name != "" {
				out.Del(textproto.CanonicalMIMEHeaderKey(name))
			}
		}
	}
	for _, name := range hopByHop {
		out.Del(name)
	}
	out.Del("Content-Length") // recomputed from the body
	out.Del("Host")
	return out
}

// Classify maps an HTTP status to an Outcome.
func Classify(status int) Outcome {
	switch {
	case status >= 200 && status < 300:
		return Outcome2xx
	case status >= 300 && status < 400:
		return Outcome3xx
	case status >= 400 && status < 500:
		return Outcome4xx
	default:
		return Outcome5xx
	}
}

func isTimeout(ctx context.Context, err error) bool {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}
