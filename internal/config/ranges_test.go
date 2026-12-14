package config

import (
	"testing"
	"time"
)

func TestParseDurationRange(t *testing.T) {
	tests := []struct {
		in       string
		min, max time.Duration
		wantErr  bool
	}{
		{"0s", 0, 0, false},
		{"0", 0, 0, false},
		{"2s", 2 * time.Second, 2 * time.Second, false},
		{"0-3s", 0, 3 * time.Second, false},
		{"1-5s", time.Second, 5 * time.Second, false},
		{"500ms-2s", 500 * time.Millisecond, 2 * time.Second, false},
		{"1s-2m", time.Second, 2 * time.Minute, false},
		{"0.5-1s", 500 * time.Millisecond, time.Second, false},
		{"", 0, 0, true},
		{"5", 0, 0, true},
		{"3s-1s", 0, 0, true},
		{"abc", 0, 0, true},
		{"1-", 0, 0, true},
	}
	for _, tt := range tests {
		got, err := ParseDurationRange(tt.in)
		if (err != nil) != tt.wantErr {
			t.Errorf("ParseDurationRange(%q) err = %v, wantErr %v", tt.in, err, tt.wantErr)
			continue
		}
		if !tt.wantErr && (got.Min != tt.min || got.Max != tt.max) {
			t.Errorf("ParseDurationRange(%q) = %v-%v, want %v-%v", tt.in, got.Min, got.Max, tt.min, tt.max)
		}
	}
}

func TestParseIntRange(t *testing.T) {
	tests := []struct {
		in       string
		min, max int
		wantErr  bool
	}{
		{"1-2", 1, 2, false},
		{"3", 3, 3, false},
		{"2-1", 0, 0, true},
		{"x", 0, 0, true},
		{"-1", 0, 0, true},
	}
	for _, tt := range tests {
		got, err := ParseIntRange(tt.in)
		if (err != nil) != tt.wantErr {
			t.Errorf("ParseIntRange(%q) err = %v, wantErr %v", tt.in, err, tt.wantErr)
			continue
		}
		if !tt.wantErr && (got.Min != tt.min || got.Max != tt.max) {
			t.Errorf("ParseIntRange(%q) = %v, want %d-%d", tt.in, got, tt.min, tt.max)
		}
	}
}

func TestParseProbability(t *testing.T) {
	for _, ok := range []string{"0", "0.3", "1", "1.0"} {
		if _, err := ParseProbability(ok); err != nil {
			t.Errorf("ParseProbability(%q) unexpected error: %v", ok, err)
		}
	}
	for _, bad := range []string{"-0.1", "1.1", "x", ""} {
		if _, err := ParseProbability(bad); err == nil {
			t.Errorf("ParseProbability(%q) expected error", bad)
		}
	}
}
