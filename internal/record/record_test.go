package record

import (
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/leogzz0/hook-quake/internal/event"
)

func TestRoundTrip(t *testing.T) {
	root := t.TempDir()
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	r, err := Create(root, Meta{Command: "listen", Seed: 42, StartedAt: start})
	if err != nil {
		t.Fatal(err)
	}
	if len(r.ID()) != 4 {
		t.Errorf("run id %q, want 4 characters", r.ID())
	}
	e := event.New(1, start, "POST", "/", http.Header{}, []byte(`{"id":"evt_1"}`))
	if err := r.SaveEvent(e); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 2; i++ {
		if err := r.AppendDelivery(Delivery{Seq: 1, EventID: "evt_1", Attempt: i, Outcome: "2xx"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Close(start.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}

	m, err := ReadMeta(r.Dir)
	if err != nil || m.Seed != 42 || m.EndedAt == nil || m.RunID != r.ID() {
		t.Errorf("meta = %+v, %v", m, err)
	}
	if n, _ := CountEvents(r.Dir); n != 1 {
		t.Errorf("CountEvents = %d", n)
	}
	ds, err := ReadDeliveries(r.Dir)
	if err != nil || len(ds) != 2 || ds[1].Attempt != 2 {
		t.Errorf("deliveries = %+v, %v", ds, err)
	}
}

func TestFindRun(t *testing.T) {
	root := t.TempDir()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var ids []string
	for i := 0; i < 3; i++ {
		r, err := Create(root, Meta{StartedAt: base.Add(time.Duration(i) * time.Hour)})
		if err != nil {
			t.Fatal(err)
		}
		r.Close(base)
		ids = append(ids, r.ID())
	}

	for _, id := range ids {
		dir, err := FindRun(root, id)
		if err != nil || filepath.Base(dir) != id {
			t.Errorf("FindRun(%q) = %q, %v", id, dir, err)
		}
	}
	dir, err := FindRun(root, "last")
	if err != nil || filepath.Base(dir) != ids[2] {
		t.Errorf("FindRun(last) = %q, %v; want %s", dir, err, ids[2])
	}
	if _, err := FindRun(root, "zzzz"); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Errorf("FindRun(zzzz) err = %v", err)
	}
	if _, err := FindRun(filepath.Join(root, "missing"), "last"); err == nil {
		t.Error("FindRun on missing root succeeded")
	}
}
