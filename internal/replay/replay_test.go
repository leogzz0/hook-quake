package replay

import (
	"net/http"
	"reflect"
	"testing"
	"time"

	"github.com/leogzz0/hook-quake/internal/deliver"
	"github.com/leogzz0/hook-quake/internal/event"
	"github.com/leogzz0/hook-quake/internal/pipeline"
	"github.com/leogzz0/hook-quake/internal/record"
)

func ev(seq int, id string) *event.Event {
	return event.New(seq, time.Time{}, http.MethodPost, "/", http.Header{}, []byte(`{"id":"`+id+`"}`))
}

func sampleRun() ([]*event.Event, []record.Delivery) {
	events := []*event.Event{ev(1, "evt_a"), ev(2, "evt_b"), ev(3, "evt_c")}
	ds := []record.Delivery{
		// evt_a: two copies; copy 2 recorded first in the log but sent later.
		{Seq: 1, EventID: "evt_a", Copy: 2, Copies: 2, Attempt: 1, OffsetMS: 3000, Outcome: "2xx", Faults: []string{"duplicate"}},
		{Seq: 1, EventID: "evt_a", Copy: 1, Copies: 2, Attempt: 1, OffsetMS: 1200, Outcome: "5xx", Faults: []string{"duplicate", "delayed"}, DelayMS: 1200},
		// evt_a copy 1 retry: not replayed, retries happen live.
		{Seq: 1, EventID: "evt_a", Copy: 1, Copies: 2, Attempt: 2, OffsetMS: 6200, Outcome: "2xx"},
		// evt_b: reordered.
		{Seq: 2, EventID: "evt_b", Copy: 1, Copies: 1, Attempt: 1, OffsetMS: 5010, Outcome: "2xx", Faults: []string{"reordered"}},
		// evt_c: cancelled at stop, never sent.
		{Seq: 3, EventID: "evt_c", Copy: 1, Copies: 1, Attempt: 1, OffsetMS: 9000, Outcome: record.OutcomeCancelled},
	}
	return events, ds
}

func TestBuild(t *testing.T) {
	events, ds := sampleRun()
	s, err := Build(events, ds, 1)
	if err != nil {
		t.Fatal(err)
	}
	if s.Deliveries != 3 || s.Skipped != 1 || len(s.Items) != 2 || s.Span != 5010*time.Millisecond {
		t.Fatalf("schedule = %+v", s)
	}
	a := s.Items[0]
	wantA := []pipeline.ReplayCopy{
		{N: 1, At: 1200 * time.Millisecond, Delay: 1200 * time.Millisecond},
		{N: 2, At: 3 * time.Second},
	}
	if a.Event.ID != "evt_a" || a.Total != 2 || !reflect.DeepEqual(a.Copies, wantA) {
		t.Errorf("evt_a = %+v", a)
	}
	b := s.Items[1]
	if b.Event.ID != "evt_b" || len(b.Copies) != 1 || !b.Copies[0].Reordered {
		t.Errorf("evt_b = %+v", b)
	}
}

func TestBuildSpeed(t *testing.T) {
	events, ds := sampleRun()
	s, err := Build(events, ds, 10)
	if err != nil {
		t.Fatal(err)
	}
	if got := s.Items[0].Copies[0].At; got != 120*time.Millisecond {
		t.Errorf("at speed 10, first copy at %v, want 120ms", got)
	}
	if _, err := Build(events, ds, 0); err == nil {
		t.Error("speed 0 accepted")
	}
}

func TestSettingsOf(t *testing.T) {
	s := SettingsOf(record.Meta{Settings: map[string]any{
		"retry": false, "retry_backoff": "1s,2s", "timeout": "3s", "retry_on": []any{"5xx", "timeout"},
		"tolerance": "2m",
	}})
	if !reflect.DeepEqual(s.RetryOn, map[deliver.Outcome]bool{deliver.Outcome5xx: true, deliver.OutcomeTimeout: true}) {
		t.Errorf("retry_on = %v", s.RetryOn)
	}
	if s.Retry || !reflect.DeepEqual(s.Backoff, []time.Duration{time.Second, 2 * time.Second}) || s.Timeout != 3*time.Second || s.Tolerance != 2*time.Minute {
		t.Errorf("settings = %+v", s)
	}
	d := SettingsOf(record.Meta{})
	if !d.Retry || len(d.Backoff) != 3 || d.Timeout != 10*time.Second || d.Tolerance != 5*time.Minute {
		t.Errorf("defaults = %+v", d)
	}
}
