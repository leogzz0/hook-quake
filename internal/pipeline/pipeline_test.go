package pipeline

import (
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/leogzz0/hook-quake/internal/config"
	"github.com/leogzz0/hook-quake/internal/console"
	"github.com/leogzz0/hook-quake/internal/deliver"
	"github.com/leogzz0/hook-quake/internal/event"
	"github.com/leogzz0/hook-quake/internal/fault"
	"github.com/leogzz0/hook-quake/internal/record"
	"github.com/leogzz0/hook-quake/internal/schedule"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// fakeDeliverer answers from a function and records what it was sent.
type fakeDeliverer struct {
	mu      sync.Mutex
	sent    []string // event IDs in send order
	respond func(id string, n int) int
	count   map[string]int
}

func (f *fakeDeliverer) Deliver(_ context.Context, e *event.Event) deliver.Result {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.count == nil {
		f.count = map[string]int{}
	}
	f.count[e.ID]++
	f.sent = append(f.sent, e.ID)
	status := 200
	if f.respond != nil {
		status = f.respond(e.ID, f.count[e.ID])
	}
	return deliver.Result{Status: status, Outcome: deliver.Classify(status), Latency: time.Millisecond}
}

type harness struct {
	clk *schedule.FakeClock
	d   *fakeDeliverer
	run *record.Run
	pl  *Pipeline
	out *strings.Builder
}

func newHarness(t *testing.T, cfg Config) *harness {
	t.Helper()
	run, err := record.Create(t.TempDir(), record.Meta{Command: "test", Seed: cfg.Seed})
	if err != nil {
		t.Fatal(err)
	}
	h := &harness{clk: schedule.NewFakeClock(t0), d: &fakeDeliverer{}, run: run, out: &strings.Builder{}}
	h.pl = New(cfg, h.clk, h.d, run, &console.Printer{Out: h.out, Err: io.Discard})
	// Always release the run's files: Windows cannot delete a temp dir with open files.
	t.Cleanup(func() {
		h.pl.Stop(time.Second)
		_ = run.Close(t0)
	})
	return h
}

func (h *harness) submit(ids ...string) []*event.Event {
	var evs []*event.Event
	for i, id := range ids {
		body := []byte(fmt.Sprintf(`{"id":%q,"type":"payment_intent.succeeded"}`, id))
		e := event.New(i+1, t0, http.MethodPost, "/", http.Header{}, body)
		h.pl.Submit(e)
		evs = append(evs, e)
	}
	return evs
}

func (h *harness) deliveries(t *testing.T) []record.Delivery {
	t.Helper()
	h.pl.Stop(time.Second)
	if err := h.run.Close(t0); err != nil {
		t.Fatal(err)
	}
	ds, err := record.ReadDeliveries(h.run.Dir)
	if err != nil {
		t.Fatal(err)
	}
	return ds
}

func eventIDs(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("evt_%03d", i)
	}
	return out
}

var chaosFaults = fault.Config{
	Dup:        0.5,
	DupCount:   config.IntRange{Min: 1, Max: 2},
	DupSpacing: config.DurationRange{Min: 0, Max: 2 * time.Second},
	Delay:      config.DurationRange{Min: 0, Max: 3 * time.Second},
}

func TestNothingLostNothingInvented(t *testing.T) {
	h := newHarness(t, Config{Seed: 42, Faults: chaosFaults, ReorderWindow: 5 * time.Second})
	ids := eventIDs(100)
	h.submit(ids...)
	h.clk.Advance(time.Hour)
	ds := h.deliveries(t)

	planner := fault.NewPlanner(42)
	want := map[string]int{}
	total := 0
	for _, id := range ids {
		n := len(planner.Plan(planner.Identity(id), chaosFaults).Copies)
		want[id] = n
		total += n
	}

	got := map[string]map[int]bool{}
	for _, d := range ds {
		if d.Outcome != "2xx" || d.Attempt != 1 {
			t.Fatalf("unexpected delivery %+v", d)
		}
		if got[d.EventID] == nil {
			got[d.EventID] = map[int]bool{}
		}
		if got[d.EventID][d.Copy] {
			t.Fatalf("%s copy %d delivered twice", d.EventID, d.Copy)
		}
		got[d.EventID][d.Copy] = true
	}
	if len(ds) != total {
		t.Errorf("%d deliveries, want %d", len(ds), total)
	}
	for id, n := range want {
		if len(got[id]) != n {
			t.Errorf("%s: %d copies delivered, want %d", id, len(got[id]), n)
		}
	}
	if len(got) != len(ids) {
		t.Errorf("%d distinct events delivered, want %d", len(got), len(ids))
	}
}

// timeline is the deliveries as (offset, event, copy), sorted.
func timeline(ds []record.Delivery) []string {
	var out []string
	for _, d := range ds {
		var faults []string // "reordered" depends on arrival order by definition, so leave it out
		for _, f := range d.Faults {
			if f != "reordered" {
				faults = append(faults, f)
			}
		}
		out = append(out, fmt.Sprintf("%08d %s copy %d %v", d.OffsetMS, d.EventID, d.Copy, faults))
	}
	sort.Strings(out)
	return out
}

func TestSameSeedSameTimelineWhateverArrivalOrder(t *testing.T) {
	ids := eventIDs(50)
	shuffled := append([]string(nil), ids...)
	rand.New(rand.NewPCG(9, 9)).Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })

	cfg := Config{Seed: 7, Faults: chaosFaults, ReorderWindow: 5 * time.Second}
	a := newHarness(t, cfg)
	a.submit(ids...)
	a.clk.Advance(time.Hour)
	b := newHarness(t, cfg)
	b.submit(shuffled...)
	b.clk.Advance(time.Hour)

	ta, tb := timeline(a.deliveries(t)), timeline(b.deliveries(t))
	if !reflect.DeepEqual(ta, tb) {
		t.Fatalf("timelines differ for the same seed:\n%v\n%v", ta[:5], tb[:5])
	}

	c := newHarness(t, Config{Seed: 8, Faults: chaosFaults, ReorderWindow: 5 * time.Second})
	c.submit(ids...)
	c.clk.Advance(time.Hour)
	if reflect.DeepEqual(ta, timeline(c.deliveries(t))) {
		t.Fatal("seeds 7 and 8 gave the same timeline")
	}
}

func TestReorderHoldsThenShuffles(t *testing.T) {
	h := newHarness(t, Config{Seed: 42, ReorderWindow: 5 * time.Second})
	ids := eventIDs(10)
	h.submit(ids...)

	h.clk.Advance(4999 * time.Millisecond)
	if len(h.d.sent) != 0 {
		t.Fatalf("%d events sent before the window closed", len(h.d.sent))
	}
	h.clk.Advance(time.Second)
	if len(h.d.sent) != 10 {
		t.Fatalf("%d events sent after the window, want 10", len(h.d.sent))
	}
	if reflect.DeepEqual(h.d.sent, ids) {
		t.Fatal("events left in arrival order")
	}
	ds := h.deliveries(t)
	reordered := 0
	for _, d := range ds {
		if len(d.Faults) > 0 && d.Faults[0] == "reordered" {
			reordered++
		}
	}
	if reordered == 0 {
		t.Error("no delivery marked reordered")
	}
	if !strings.Contains(h.out.String(), "reordered  · 200") {
		t.Errorf("console:\n%s", h.out.String())
	}
}

func TestRetryFollowsBackoff(t *testing.T) {
	h := newHarness(t, Config{
		Seed: 1, Retry: true, RetryOn: RetryOnNon2xx,
		Backoff: []time.Duration{5 * time.Second, 30 * time.Second, 2 * time.Minute},
	})
	h.d.respond = func(string, int) int { return 500 }
	h.submit("evt_1")

	steps := []struct {
		advance time.Duration
		sent    int
	}{
		{0, 1},
		{4999 * time.Millisecond, 1},
		{time.Millisecond, 2}, // t=5s
		{30 * time.Second, 3}, // t=35s
		{2 * time.Minute, 4},  // t=155s
		{time.Hour, 4},        // retries exhausted
	}
	for i, s := range steps {
		h.clk.Advance(s.advance)
		if len(h.d.sent) != s.sent {
			t.Fatalf("step %d: %d attempts, want %d", i, len(h.d.sent), s.sent)
		}
	}
	ds := h.deliveries(t)
	wantOffsets := []int64{0, 5000, 35000, 155000}
	for i, d := range ds {
		if d.Attempt != i+1 || d.OffsetMS != wantOffsets[i] || d.Status != 500 {
			t.Errorf("attempt %d: %+v", i+1, d)
		}
	}
	if !strings.Contains(h.out.String(), "retry 3  · 500") {
		t.Errorf("console:\n%s", h.out.String())
	}
}

func TestRetryStopsOnSuccess(t *testing.T) {
	h := newHarness(t, Config{Seed: 1, Retry: true, RetryOn: RetryOnNon2xx, Backoff: DefaultBackoff})
	h.d.respond = func(_ string, n int) int {
		if n < 3 {
			return 503
		}
		return 200
	}
	h.submit("evt_1")
	h.clk.Advance(time.Hour)
	if len(h.d.sent) != 3 {
		t.Errorf("%d attempts, want 3", len(h.d.sent))
	}
}

func TestRetryOff(t *testing.T) {
	h := newHarness(t, Config{Seed: 1, Retry: false, RetryOn: RetryOnNon2xx, Backoff: DefaultBackoff})
	h.d.respond = func(string, int) int { return 500 }
	h.submit("evt_1")
	h.clk.Advance(time.Hour)
	if len(h.d.sent) != 1 {
		t.Errorf("%d attempts, want 1", len(h.d.sent))
	}
}

func TestStopCancelsScheduled(t *testing.T) {
	h := newHarness(t, Config{
		Seed: 1, ReorderWindow: 5 * time.Second,
		Faults: fault.Config{Delay: config.DurationRange{Min: 10 * time.Second, Max: 10 * time.Second}},
	})
	h.submit("evt_1", "evt_2")     // held in the reorder window
	h.clk.Advance(6 * time.Second) // released, now waiting on the 10s delay
	h.submit("evt_3")              // held in a new window
	ds := h.deliveries(t)          // stops the pipeline

	if len(h.d.sent) != 0 {
		t.Errorf("%d sent, want 0", len(h.d.sent))
	}
	if len(ds) != 3 {
		t.Fatalf("%d records, want 3 cancelled", len(ds))
	}
	for _, d := range ds {
		if d.Outcome != record.OutcomeCancelled {
			t.Errorf("record %+v, want cancelled", d)
		}
	}
}

func TestReplaySendsAtRecordedOffsets(t *testing.T) {
	h := newHarness(t, Config{Seed: 1, Retry: true, RetryOn: RetryOnNon2xx, Backoff: []time.Duration{5 * time.Second}})
	h.d.respond = func(id string, n int) int {
		if id == "evt_b" && n == 1 {
			return 500 // fails once, then the live retry succeeds
		}
		return 200
	}
	evs := []*event.Event{
		event.New(1, t0, http.MethodPost, "/", http.Header{}, []byte(`{"id":"evt_a","type":"t"}`)),
		event.New(2, t0, http.MethodPost, "/", http.Header{}, []byte(`{"id":"evt_b","type":"t"}`)),
	}
	// evt_a had 3 copies in the original run, but copy 2 was never sent.
	h.pl.Replay(evs[0], []ReplayCopy{{N: 1, At: time.Second, Delay: time.Second}, {N: 3, At: 4 * time.Second}}, 3)
	h.pl.Replay(evs[1], []ReplayCopy{{N: 1, At: 2 * time.Second, Reordered: true}}, 1)

	done := make(chan struct{})
	go func() { h.pl.Wait(); close(done) }()

	h.clk.Advance(999 * time.Millisecond)
	if len(h.d.sent) != 0 {
		t.Fatalf("sent %v before the first offset", h.d.sent)
	}
	h.clk.Advance(time.Hour)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Wait did not return after everything was sent")
	}
	if want := []string{"evt_a", "evt_b", "evt_a", "evt_b"}; !reflect.DeepEqual(h.d.sent, want) {
		t.Errorf("sent %v, want %v", h.d.sent, want)
	}

	ds := h.deliveries(t)
	got := []string{}
	for _, d := range ds {
		got = append(got, fmt.Sprintf("%d %s copy %d/%d attempt %d %v", d.OffsetMS, d.EventID, d.Copy, d.Copies, d.Attempt, d.Faults))
	}
	want := []string{
		"1000 evt_a copy 1/3 attempt 1 [duplicate delayed]",
		"2000 evt_b copy 1/1 attempt 1 [reordered]",
		"4000 evt_a copy 3/3 attempt 1 [duplicate]",
		"7000 evt_b copy 1/1 attempt 2 [reordered]",
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("deliveries:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestStaleIsHeldAndNotRetried(t *testing.T) {
	h := newHarness(t, Config{
		Seed:   1,
		Faults: fault.Config{Stale: 1, Tolerance: time.Minute, DupCount: config.IntRange{Min: 1, Max: 1}},
		Retry:  true, RetryOn: RetryOnNon2xx, Backoff: DefaultBackoff,
	})
	h.d.respond = func(string, int) int { return 400 } // the app rejects the old signature
	h.submit("evt_1")

	h.clk.Advance(66*time.Second - time.Millisecond) // 1m tolerance + a tenth of it
	if len(h.d.sent) != 0 {
		t.Fatal("stale event sent before the tolerance passed")
	}
	h.clk.Advance(time.Millisecond)
	if len(h.d.sent) != 1 {
		t.Fatalf("%d attempts at the hold, want 1", len(h.d.sent))
	}
	h.clk.Advance(time.Hour)
	ds := h.deliveries(t)
	if len(ds) != 1 {
		t.Fatalf("stale copy was retried: %+v", ds)
	}
	d := ds[0]
	if d.OffsetMS != 66_000 || d.DelayMS != 66_000 || !reflect.DeepEqual(d.Faults, []string{"stale"}) {
		t.Errorf("delivery = %+v", d)
	}
	if !strings.Contains(h.out.String(), "stale (held 1m6s)  · 400") {
		t.Errorf("console:\n%s", h.out.String())
	}
}
