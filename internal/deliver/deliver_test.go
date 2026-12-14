package deliver

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/leogzz0/hook-quake/internal/event"
)

func testEvent() *event.Event {
	return event.New(1, time.Now(), http.MethodPost, "/", http.Header{"Content-Type": {"application/json"}}, []byte(`{"id":"evt_1"}`))
}

func TestDeliverClassifiesStatus(t *testing.T) {
	for _, status := range []int{200, 204, 302, 400, 409, 500, 503} {
		app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if status == 302 {
				w.Header().Set("Location", "/elsewhere")
			}
			w.WriteHeader(status)
		}))
		res := New(app.URL, time.Second).Deliver(context.Background(), testEvent())
		app.Close()
		if res.Status != status || res.Outcome != Classify(status) || res.Err != nil {
			t.Errorf("status %d: got %+v", status, res)
		}
	}
}

func TestDeliverTimeout(t *testing.T) {
	release := make(chan struct{})
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
	}))
	defer app.Close()
	defer close(release)

	res := New(app.URL, 50*time.Millisecond).Deliver(context.Background(), testEvent())
	if res.Outcome != OutcomeTimeout || res.Status != 0 {
		t.Errorf("got %+v, want timeout", res)
	}
}

func TestDeliverConnectionRefused(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()

	res := New("http://"+addr, time.Second).Deliver(context.Background(), testEvent())
	if res.Outcome != OutcomeError || res.Err == nil {
		t.Errorf("got %+v, want error", res)
	}
}

func TestEndToEndDropsHopByHop(t *testing.T) {
	h := http.Header{
		"Connection":        {"keep-alive, X-Custom-Hop"},
		"Keep-Alive":        {"timeout=5"},
		"Transfer-Encoding": {"chunked"},
		"X-Custom-Hop":      {"x"},
		"Content-Length":    {"999"},
		"Stripe-Signature":  {"t=1,v1=abc"},
	}
	out := endToEnd(h)
	for _, name := range []string{"Connection", "Keep-Alive", "Transfer-Encoding", "X-Custom-Hop", "Content-Length"} {
		if out.Get(name) != "" {
			t.Errorf("%s kept", name)
		}
	}
	if out.Get("Stripe-Signature") != "t=1,v1=abc" {
		t.Errorf("Stripe-Signature lost")
	}
	if h.Get("Connection") == "" {
		t.Errorf("input header was modified")
	}
}
