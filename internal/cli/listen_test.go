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
		retry: "on", stale: "off", recordDir: ".hook-quake/runs",
	}
}

func TestValidateReadmeExample(t *testing.T) {
	f := validFlags()
	f.dup, f.reorderWindow, f.delay, f.seed = "0.3", "5s", "0-3s", "42"
	o, err := f.validate()
	if err != nil {
		t.Fatal(err)
	}
	if o.Seed != 42 || o.Dup != 0.3 || o.ReorderWindow != 5*time.Second || o.Delay.Max != 3*time.Second || !o.Retry || o.Stale {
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
