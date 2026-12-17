// Package replay rebuilds the delivery schedule of a recorded run.
//
// A replay re-sends every first-attempt delivery of the original run: the same
// events, the same copies, at the same offsets from the start, with the same
// bytes. Retries are not copied: they happened because the app failed, so in a
// replay they happen live, under the original run's retry settings.
package replay

import (
	"fmt"
	"sort"
	"time"

	"github.com/leogzz0/hook-quake/internal/config"
	"github.com/leogzz0/hook-quake/internal/deliver"
	"github.com/leogzz0/hook-quake/internal/event"
	"github.com/leogzz0/hook-quake/internal/fault"
	"github.com/leogzz0/hook-quake/internal/pipeline"
	"github.com/leogzz0/hook-quake/internal/record"
)

// Item is one event and the copies of it to send.
type Item struct {
	Event  *event.Event
	Copies []pipeline.ReplayCopy
	Total  int // copies of the event in the original run
}

// Schedule is everything a replay will send.
type Schedule struct {
	Items      []Item
	Deliveries int           // first-attempt deliveries to send
	Skipped    int           // events never delivered in the original (cancelled at stop)
	Span       time.Duration // offset of the last delivery
}

// Build makes the schedule from a run's events and deliveries. Offsets are
// divided by speed (2 means twice as fast); speed must be positive.
func Build(events []*event.Event, ds []record.Delivery, speed float64) (Schedule, error) {
	if speed <= 0 {
		return Schedule{}, fmt.Errorf("speed must be positive, got %g", speed)
	}
	bySeq := map[int][]record.Delivery{}
	for _, d := range ds {
		if d.Attempt == 1 && d.Outcome != record.OutcomeCancelled {
			bySeq[d.Seq] = append(bySeq[d.Seq], d)
		}
	}

	var s Schedule
	for _, e := range events {
		sent := bySeq[e.Seq]
		if len(sent) == 0 {
			s.Skipped++
			continue
		}
		sort.SliceStable(sent, func(i, j int) bool { return sent[i].OffsetMS < sent[j].OffsetMS })
		it := Item{Event: e, Total: sent[0].Copies}
		for _, d := range sent {
			at := scale(time.Duration(d.OffsetMS)*time.Millisecond, speed)
			it.Copies = append(it.Copies, pipeline.ReplayCopy{
				N:         d.Copy,
				At:        at,
				Delay:     time.Duration(d.DelayMS) * time.Millisecond,
				Reordered: has(d.Faults, "reordered"),
				Stale:     has(d.Faults, "stale"),
			})
			s.Span = max(s.Span, at)
		}
		s.Deliveries += len(it.Copies)
		s.Items = append(s.Items, it)
	}
	return s, nil
}

// Settings are the delivery settings a replay inherits from the original run.
type Settings struct {
	Retry   bool
	RetryOn map[deliver.Outcome]bool
	Backoff []time.Duration
	Timeout time.Duration
	// Tolerance is the run's signature tolerance, for the old-signature warning.
	Tolerance time.Duration
}

// SettingsOf reads the retry and timeout settings recorded in a run's meta,
// falling back to the listen defaults for anything missing.
func SettingsOf(m record.Meta) Settings {
	s := Settings{
		Retry: true, RetryOn: pipeline.RetryOnNon2xx, Backoff: pipeline.DefaultBackoff,
		Timeout: 10 * time.Second, Tolerance: fault.DefaultTolerance,
	}
	if v, ok := m.Settings["retry"].(bool); ok {
		s.Retry = v
	}
	if v, ok := m.Settings["retry_backoff"].(string); ok {
		if b, err := config.ParseDurationList(v); err == nil {
			s.Backoff = b
		}
	}
	if v, ok := m.Settings["retry_on"].([]any); ok && len(v) > 0 {
		on := map[deliver.Outcome]bool{}
		for _, o := range v {
			if name, ok := o.(string); ok {
				on[deliver.Outcome(name)] = true
			}
		}
		s.RetryOn = on
	}
	if v, ok := m.Settings["tolerance"].(string); ok {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			s.Tolerance = d
		}
	}
	if v, ok := m.Settings["timeout"].(string); ok {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			s.Timeout = d
		}
	}
	return s
}

// ScaleAll divides each duration by speed.
func ScaleAll(ds []time.Duration, speed float64) []time.Duration {
	out := make([]time.Duration, len(ds))
	for i, d := range ds {
		out[i] = scale(d, speed)
	}
	return out
}

func scale(d time.Duration, speed float64) time.Duration {
	if speed == 1 {
		return d
	}
	return time.Duration(float64(d) / speed)
}

func has(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}
