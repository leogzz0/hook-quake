package cli

import (
	"strings"
	"testing"
	"time"
)

func validFlags() listenFlags {
	return listenFlags{
		port: 4400, forward: "http://localhost:8000/webhooks", timeout: 10 * time.Second,
		dup: "0", dupCount: "1-2", dupSpacing: "0-2s", reorderWindow: "0s", delay: "0s", retryBackoff: "none",
		retry: "on", stale: "off", tolerance: 5 * time.Minute, recordDir: ".hook-quake/runs",
	}
}

func TestValidateReadmeExample(t *testing.T) {
	f := validFlags()
	f.dup, f.reorderWindow, f.delay, f.seed = "0.3", "5s", "0-3s", "42"
	o, err := f.validate()
	if err != nil {
		t.Fatal(err)
	}
	if o.Seed != 42 || o.Dup != 0.3 || o.ReorderWindow != 5*time.Second || o.Delay.Max != 3*time.Second || !o.Retry || o.Stale != 0 {
		t.Errorf("options = %+v", o)
	}
	if o.faultSummary() == "none (pass-through)" {
		t.Error("no faults in summary")
	}
}

func TestValidateRandomSeed(t *testing.T) {
	o, err := validFlags().validate()
	if err != nil {
		t.Fatal(err)
	}
	if o.Seed < 0 || o.Seed >= 1_000_000 {
		t.Errorf("seed = %d", o.Seed)
	}
	if o.faultSummary() != "none (pass-through)" {
		t.Error("defaults should request no faults")
	}
}

func TestValidateErrors(t *testing.T) {
	tests := []struct {
		mut  func(*listenFlags)
		want string
	}{
		{func(f *listenFlags) { f.forward = "" }, "--forward is required"},
		{func(f *listenFlags) { f.forward = "localhost:8000" }, "--forward"},
		{func(f *listenFlags) { f.forward = "ftp://x" }, "--forward"},
		{func(f *listenFlags) { f.port = 0 }, "--port"},
		{func(f *listenFlags) { f.dup = "1.5" }, "--dup"},
		{func(f *listenFlags) { f.dupCount = "0" }, "--dup-count"},
		{func(f *listenFlags) { f.reorderWindow = "1-5s" }, "--reorder-window"},
		{func(f *listenFlags) { f.delay = "5" }, "--delay"},
		{func(f *listenFlags) { f.retry = "maybe" }, "--retry"},
		{func(f *listenFlags) { f.seed = "abc" }, "--seed"},
		{func(f *listenFlags) { f.stale = "sometimes" }, "--stale"},
		{func(f *listenFlags) { f.stale = "2" }, "--stale"},
		{func(f *listenFlags) { f.tolerance = 0 }, "--tolerance"},
	}
	for _, tt := range tests {
		f := validFlags()
		tt.mut(&f)
		_, err := f.validate()
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("want error containing %q, got %v", tt.want, err)
		}
	}
}

func TestValidateStale(t *testing.T) {
	for in, want := range map[string]float64{"off": 0, "on": 1, "0.25": 0.25} {
		f := validFlags()
		f.stale = in
		o, err := f.validate()
		if err != nil {
			t.Fatalf("--stale %s: %v", in, err)
		}
		if o.Stale != want {
			t.Errorf("--stale %s = %g, want %g", in, o.Stale, want)
		}
	}
}

func TestLatenessNote(t *testing.T) {
	f := validFlags()
	f.retryBackoff = "5s,30s,2m" // 2m35s of waits + 3 timeouts of 10s: under 5m
	o, err := f.validate()
	if err != nil {
		t.Fatal(err)
	}
	if note := o.latenessNote(); note != nil {
		t.Errorf("default settings should not warn, got %q", note)
	}

	f.retryBackoff = "5s,30s,2m,10m"
	if o, err = f.validate(); err != nil {
		t.Fatal(err)
	}
	if o.latest() != 5*time.Second+30*time.Second+2*time.Minute+10*time.Minute+4*10*time.Second {
		t.Errorf("latest = %s", o.latest())
	}
	note := o.latenessNote()
	if len(note) == 0 || !strings.Contains(note[0], "13m15s") || !strings.Contains(note[0], "5m0s") {
		t.Errorf("want a note about 13m15s past 5m0s, got %q", note)
	}

	o.Stale = 0.1 // stale runs are late on purpose
	if o.latenessNote() != nil {
		t.Error("no note expected with --stale")
	}
}
