// Package config parses hook-quake flag and scenario values.
package config

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// DurationRange is a fixed ("2s") or random ("0-5s") duration.
type DurationRange struct {
	Min, Max time.Duration
}

// IsZero reports whether the range is 0s.
func (r DurationRange) IsZero() bool { return r.Min == 0 && r.Max == 0 }

func (r DurationRange) String() string {
	if r.Min == r.Max {
		return r.Min.String()
	}
	if r.Min == 0 {
		return "0-" + r.Max.String()
	}
	return r.Min.String() + "-" + r.Max.String()
}

// ParseDurationRange parses "2s", "0-5s", "500ms-2s" or "1s-1m".
// In "0-5s" the unit of the upper bound applies to a unitless lower bound.
func ParseDurationRange(s string) (DurationRange, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return DurationRange{}, fmt.Errorf("empty duration")
	}
	lo, hi, isRange := strings.Cut(s, "-")
	if !isRange {
		d, err := parseDur(s, "")
		if err != nil {
			return DurationRange{}, err
		}
		return DurationRange{d, d}, nil
	}
	max, err := parseDur(hi, "")
	if err != nil {
		return DurationRange{}, fmt.Errorf("invalid duration range %q: %w", s, err)
	}
	min, err := parseDur(lo, unitOf(hi))
	if err != nil {
		return DurationRange{}, fmt.Errorf("invalid duration range %q: %w", s, err)
	}
	if min > max {
		return DurationRange{}, fmt.Errorf("invalid duration range %q: lower bound is above upper bound", s)
	}
	return DurationRange{min, max}, nil
}

func parseDur(s, defaultUnit string) (time.Duration, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, fmt.Errorf("empty duration")
	}
	if _, err := strconv.ParseFloat(s, 64); err == nil {
		if s == "0" {
			return 0, nil
		}
		if defaultUnit == "" {
			return 0, fmt.Errorf("duration %q needs a unit, like %ss", s, s)
		}
		s += defaultUnit
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, fmt.Errorf("invalid duration %q", s)
	}
	if d < 0 {
		return 0, fmt.Errorf("duration %q is negative", s)
	}
	return d, nil
}

// unitOf returns the trailing unit letters of a duration like "5s" or "200ms".
func unitOf(s string) string {
	s = strings.TrimSpace(s)
	i := len(s)
	for i > 0 && (s[i-1] < '0' || s[i-1] > '9') && s[i-1] != '.' {
		i--
	}
	return s[i:]
}

// IntRange is a fixed ("2") or random ("1-3") count.
type IntRange struct {
	Min, Max int
}

func (r IntRange) String() string {
	if r.Min == r.Max {
		return strconv.Itoa(r.Min)
	}
	return fmt.Sprintf("%d-%d", r.Min, r.Max)
}

// ParseIntRange parses "2" or "1-3". Values must be non-negative.
func ParseIntRange(s string) (IntRange, error) {
	s = strings.TrimSpace(s)
	lo, hi, isRange := strings.Cut(s, "-")
	if !isRange {
		hi = lo
	}
	min, err1 := strconv.Atoi(strings.TrimSpace(lo))
	max, err2 := strconv.Atoi(strings.TrimSpace(hi))
	if err1 != nil || err2 != nil || min < 0 || max < 0 {
		return IntRange{}, fmt.Errorf("invalid count %q: want a number like 2 or a range like 1-3", s)
	}
	if min > max {
		return IntRange{}, fmt.Errorf("invalid count %q: lower bound is above upper bound", s)
	}
	return IntRange{min, max}, nil
}

// ParseDurationList parses a comma-separated list like "5s,30s,2m".
// "none" or an empty string gives an empty list.
func ParseDurationList(s string) ([]time.Duration, error) {
	s = strings.TrimSpace(s)
	if s == "" || s == "none" {
		return nil, nil
	}
	var out []time.Duration
	for _, part := range strings.Split(s, ",") {
		d, err := parseDur(part, "")
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, nil
}

// ParseProbability parses a number between 0 and 1.
func ParseProbability(s string) (float64, error) {
	p, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil || p < 0 || p > 1 {
		return 0, fmt.Errorf("invalid probability %q: want a number from 0 to 1", s)
	}
	return p, nil
}
