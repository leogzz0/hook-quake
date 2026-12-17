package report

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/leogzz0/hook-quake/internal/record"
)

var start = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func sample() (record.Meta, []record.Delivery) {
	end := start.Add(2*time.Minute + 14*time.Second)
	meta := record.Meta{RunID: "7c1e", Name: "payments-bad-day", Command: "run", Seed: 42, StartedAt: start, EndedAt: &end}
	ds := []record.Delivery{
		// evt_8f2a: duplicated (3 copies), delayed 1s; copy 1 fails twice then succeeds.
		{Seq: 1, EventID: "evt_8f2a", Type: "payment_intent.succeeded", Copy: 1, Copies: 3, Attempt: 1, Outcome: "5xx", Status: 500, Faults: []string{"duplicate", "delayed"}, DelayMS: 1000},
		{Seq: 1, EventID: "evt_8f2a", Type: "payment_intent.succeeded", Copy: 2, Copies: 3, Attempt: 1, Outcome: "2xx", Status: 200, Faults: []string{"duplicate"}},
		{Seq: 1, EventID: "evt_8f2a", Type: "payment_intent.succeeded", Copy: 3, Copies: 3, Attempt: 1, Outcome: "2xx", Status: 200, Faults: []string{"duplicate"}},
		{Seq: 1, EventID: "evt_8f2a", Type: "payment_intent.succeeded", Copy: 1, Copies: 3, Attempt: 2, Outcome: "5xx", Status: 500, Faults: []string{"duplicate"}},
		{Seq: 1, EventID: "evt_8f2a", Type: "payment_intent.succeeded", Copy: 1, Copies: 3, Attempt: 3, Outcome: "2xx", Status: 200, Faults: []string{"duplicate"}},
		// evt_91c0: reordered, delayed 2s, one 500 then OK.
		{Seq: 2, EventID: "evt_91c0", Type: "invoice.paid", Copy: 1, Copies: 1, Attempt: 1, Outcome: "5xx", Status: 500, Faults: []string{"reordered", "delayed"}, DelayMS: 2000},
		{Seq: 2, EventID: "evt_91c0", Type: "invoice.paid", Copy: 1, Copies: 1, Attempt: 2, Outcome: "2xx", Status: 200, Faults: []string{"reordered"}},
		// evt_77de: timed out, then its retry was cancelled at stop.
		{Seq: 3, EventID: "evt_77de", Type: "invoice.paid", Copy: 1, Copies: 1, Attempt: 1, Outcome: "timeout"},
		{Seq: 3, EventID: "evt_77de", Type: "invoice.paid", Copy: 1, Copies: 1, Attempt: 2, Outcome: record.OutcomeCancelled},
	}
	return meta, ds
}

func TestBuild(t *testing.T) {
	meta, ds := sample()
	s := Build(meta, 3, ds).Summary

	checks := []struct {
		name      string
		got, want int64
	}{
		{"received", int64(s.Received), 3},
		{"deliveries", int64(s.Deliveries), 8},
		{"duplicated", int64(s.Duplicated), 1},
		{"extra copies", int64(s.ExtraCopy), 2},
		{"reordered", int64(s.Reordered), 1},
		{"delayed", int64(s.Delayed), 2},
		{"avg delay", s.AvgDelayMS, 1500},
		{"retries", int64(s.Retries), 3},
		{"cancelled", int64(s.Cancelled), 1},
		{"duration", s.DurationMS, 134000},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("%s = %d, want %d", c.name, c.got, c.want)
		}
	}

	if len(s.Responses) != 3 {
		t.Fatalf("responses = %+v", s.Responses)
	}
	r2xx, r5xx, rTimeout := s.Responses[0], s.Responses[1], s.Responses[2]
	if r2xx.Outcome != "2xx" || r2xx.Count != 4 || len(r2xx.Events) != 0 {
		t.Errorf("2xx = %+v", r2xx)
	}
	if r5xx.Outcome != "5xx" || r5xx.Count != 3 || len(r5xx.Events) != 2 ||
		r5xx.Events[0].ID != "evt_8f2a" || r5xx.Events[0].Count != 2 || r5xx.Events[1].Count != 1 {
		t.Errorf("5xx = %+v", r5xx)
	}
	if rTimeout.Outcome != "timeout" || rTimeout.Count != 1 {
		t.Errorf("timeout = %+v", rTimeout)
	}
}

func TestText(t *testing.T) {
	meta, ds := sample()
	got := Text(Build(meta, 3, ds).Summary)
	for _, want := range []string{
		"hook-quake run payments-bad-day  run=7c1e  seed=42  duration=00:02:14",
		"Received from provider     3 events",
		"Delivered to app           8 deliveries",
		"  duplicated               1 event  (+2 copies)",
		"  reordered                1 event",
		"  delayed (avg)            1.5s  (2 events)",
		"  provider retries         3",
		"  cancelled at stop        1 delivery",
		"  5xx                      3     evt_8f2a (payment_intent.succeeded) x2, evt_91c0 (invoice.paid) x1",
		"  timeout                  1     evt_77de (invoice.paid) x1",
		"Replay     hook-quake replay 7c1e",
	} {
		if !strings.Contains(got, want+"\n") {
			t.Errorf("missing line %q in:\n%s", want, got)
		}
	}
}

func TestTextTruncatesLongLists(t *testing.T) {
	var ds []record.Delivery
	for i := 0; i < 8; i++ {
		ds = append(ds, record.Delivery{Seq: i + 1, EventID: "evt_" + string(rune('a'+i)), Attempt: 1, Copies: 1, Copy: 1, Outcome: "5xx"})
	}
	got := Text(Build(record.Meta{RunID: "x", Command: "listen"}, 8, ds).Summary)
	if !strings.Contains(got, "+3 more") {
		t.Errorf("no truncation:\n%s", got)
	}
	if !strings.Contains(got, "duration=unfinished") {
		t.Errorf("unfinished run not shown:\n%s", got)
	}
}

func TestLoadAndWrite(t *testing.T) {
	root := t.TempDir()
	run, err := record.Create(root, record.Meta{Command: "listen", Seed: 1, StartedAt: start})
	if err != nil {
		t.Fatal(err)
	}
	if err := run.AppendDelivery(record.Delivery{Seq: 1, EventID: "evt_1", Copy: 1, Copies: 1, Attempt: 1, Outcome: "2xx", Status: 200}); err != nil {
		t.Fatal(err)
	}
	if err := run.Close(start.Add(time.Second)); err != nil {
		t.Fatal(err)
	}

	r, err := Load(run.Dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := Write(run.Dir, r); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(run.Dir, "report.json"))
	if err != nil {
		t.Fatal(err)
	}
	var back Report
	if err := json.Unmarshal(data, &back); err != nil {
		t.Fatal(err)
	}
	if back.Summary.Deliveries != 1 || len(back.Deliveries) != 1 || back.Summary.RunID != run.ID() {
		t.Errorf("report.json = %+v", back)
	}
}

func TestTextNoTrailingSpaces(t *testing.T) {
	meta, ds := sample()
	for _, line := range strings.Split(Text(Build(meta, 3, ds).Summary), "\n") {
		if strings.TrimRight(line, " ") != line {
			t.Errorf("trailing spaces: %q", line)
		}
	}
}

func TestCompare(t *testing.T) {
	before := Summary{RunID: "7c1e", Deliveries: 31, Retries: 2, Responses: []OutcomeLine{
		{Outcome: "2xx", Count: 27}, {Outcome: "5xx", Count: 3}, {Outcome: "timeout", Count: 1},
	}}
	after := Summary{RunID: "a1b2", Deliveries: 28, Responses: []OutcomeLine{{Outcome: "2xx", Count: 28}}}
	got := Compare(before, after)
	for _, want := range []string{
		"Compared with run 7c1e",
		"  deliveries               31       28  (-3)",
		"  2xx                      27       28  (+1)",
		"  5xx                      3        0  (-3)",
		"  timeout                  1        0  (-1)",
		"  provider retries         2        0  (-2)",
	} {
		if !strings.Contains(got, want+"\n") {
			t.Errorf("missing %q in:\n%s", want, got)
		}
	}
	if strings.Index(got, "5xx") > strings.Index(got, "timeout") {
		t.Errorf("outcomes out of order:\n%s", got)
	}
}

func TestStaleCounted(t *testing.T) {
	meta, ds := sample()
	if s := Build(meta, 3, ds).Summary; s.Stale != 0 || strings.Contains(Text(s), "stale") {
		t.Errorf("no stale events, but Stale=%d or a stale row:\n%s", s.Stale, Text(s))
	}
	ds = append(ds, record.Delivery{
		Seq: 4, EventID: "evt_old", Type: "invoice.paid", Copy: 1, Copies: 1, Attempt: 1,
		Outcome: "4xx", Status: 400, Faults: []string{"stale"}, DelayMS: 330_000,
	})
	s := Build(meta, 4, ds).Summary
	if s.Stale != 1 || s.Delayed != 2 {
		t.Errorf("Stale=%d Delayed=%d, want 1 and 2 (a stale hold is not a delay)", s.Stale, s.Delayed)
	}
	if !strings.Contains(Text(s), "  stale (past tolerance)   1 event\n") {
		t.Errorf("text:\n%s", Text(s))
	}
}
