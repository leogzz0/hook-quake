package cli

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/leogzz0/hook-quake/internal/event"
	"github.com/leogzz0/hook-quake/internal/record"
)

type got struct {
	sig  string
	body []byte
}

// originalRun writes a finished run to root, as listen would have, and returns its ID.
func originalRun(t *testing.T, root, forward string) (string, []*event.Event) {
	t.Helper()
	start := time.Now().Add(-time.Minute)
	run, err := record.Create(root, record.Meta{
		Command: "listen", Seed: 42, Forward: forward, StartedAt: start,
		Settings: map[string]any{"retry": true, "retry_backoff": "1s", "timeout": "2s"},
	})
	if err != nil {
		t.Fatal(err)
	}
	h := http.Header{"Content-Type": {"application/json"}, "Stripe-Signature": {"t=1,v1=abc"}}
	evs := []*event.Event{
		event.New(1, start, http.MethodPost, "/", h, []byte("{\"id\":\"evt_a\", \"type\":\"payment_intent.succeeded\"}")),
		event.New(2, start, http.MethodPost, "/", h, []byte(`{"id":"evt_b","type":"invoice.paid"}`)),
		event.New(3, start, http.MethodPost, "/", h, []byte(`{"id":"evt_c","type":"invoice.paid"}`)),
	}
	for _, e := range evs {
		if err := run.SaveEvent(e); err != nil {
			t.Fatal(err)
		}
	}
	for _, d := range []record.Delivery{
		{Seq: 1, EventID: "evt_a", Type: "payment_intent.succeeded", Copy: 1, Copies: 2, Attempt: 1, OffsetMS: 100, Status: 500, Outcome: "5xx", Faults: []string{"duplicate"}},
		{Seq: 1, EventID: "evt_a", Type: "payment_intent.succeeded", Copy: 2, Copies: 2, Attempt: 1, OffsetMS: 300, Status: 200, Outcome: "2xx", Faults: []string{"duplicate"}},
		{Seq: 1, EventID: "evt_a", Type: "payment_intent.succeeded", Copy: 1, Copies: 2, Attempt: 2, OffsetMS: 1100, Status: 200, Outcome: "2xx", Faults: []string{"duplicate"}},
		{Seq: 2, EventID: "evt_b", Type: "invoice.paid", Copy: 1, Copies: 1, Attempt: 1, OffsetMS: 200, Status: 200, Outcome: "2xx"},
		{Seq: 3, EventID: "evt_c", Type: "invoice.paid", Copy: 1, Copies: 1, Attempt: 1, OffsetMS: 900, Outcome: record.OutcomeCancelled},
	} {
		if err := run.AppendDelivery(d); err != nil {
			t.Fatal(err)
		}
	}
	if err := run.Close(start.Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return run.ID(), evs
}

func TestReplayResendsRecordedDeliveries(t *testing.T) {
	var mu sync.Mutex
	var received []got
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		received = append(received, got{r.Header.Get("Stripe-Signature"), body})
		mu.Unlock()
		w.WriteHeader(http.StatusOK) // the "fixed" app: everything succeeds now
	}))
	defer app.Close()

	root := t.TempDir()
	id, evs := originalRun(t, root, app.URL)

	var out, errOut bytes.Buffer
	err := Replay(context.Background(), ReplayOptions{RunID: id, RecordDir: root, Speed: 10}, &out, &errOut)
	if err != nil {
		t.Fatalf("Replay: %v\n%s", err, errOut.String())
	}

	// 3 first attempts (evt_a x2, evt_b); the original retry is not copied and
	// none is needed; evt_c was never sent originally, so it is skipped.
	if len(received) != 3 {
		t.Fatalf("app received %d deliveries, want 3", len(received))
	}
	wantOrder := [][]byte{evs[0].Body, evs[1].Body, evs[0].Body}
	for i, r := range received {
		if !bytes.Equal(r.body, wantOrder[i]) {
			t.Errorf("delivery %d body = %q, want %q", i, r.body, wantOrder[i])
		}
		if r.sig != "t=1,v1=abc" {
			t.Errorf("delivery %d lost its signature header: %q", i, r.sig)
		}
	}

	s := out.String()
	for _, want := range []string{
		"hook-quake replay " + id,
		"sending      3 deliveries of 2 events over 30ms at 10x speed",
		"skipping     1 event never delivered in the original run",
		"hook-quake replay of " + id,
		"Compared with run " + id,
		"  deliveries               4        3  (-1)",
		"  5xx                      1        0  (-1)",
		"  provider retries         1        0  (-1)",
	} {
		if !strings.Contains(s, want) {
			t.Errorf("output missing %q:\n%s", want, s)
		}
	}
	if strings.Contains(s, "note: these events carry signatures") {
		t.Errorf("signature note shown for a 1-minute-old run:\n%s", s)
	}

	// The replay is itself a run that can be found and replayed.
	dir, err := record.FindRun(root, "last")
	if err != nil {
		t.Fatal(err)
	}
	meta, err := record.ReadMeta(dir)
	if err != nil || meta.ReplayOf != id || meta.Command != "replay" || meta.Seed != 42 {
		t.Errorf("replay meta = %+v, %v", meta, err)
	}
}

func TestReplayErrors(t *testing.T) {
	root := t.TempDir()
	if err := Replay(context.Background(), ReplayOptions{RunID: "nope", RecordDir: root, Speed: 1}, io.Discard, io.Discard); err == nil {
		t.Error("replay of a missing run succeeded")
	}
	id, _ := originalRun(t, root, "http://127.0.0.1:1")
	if err := Replay(context.Background(), ReplayOptions{RunID: id, RecordDir: root, Speed: 0}, io.Discard, io.Discard); err == nil {
		t.Error("speed 0 accepted")
	}
	err := Replay(context.Background(), ReplayOptions{RunID: id, RecordDir: root, Speed: 1, Forward: "not a url"}, io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "--forward") {
		t.Errorf("bad --forward: %v", err)
	}
}
