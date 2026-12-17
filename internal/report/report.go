// Package report summarizes a recorded run.
package report

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/leogzz0/hook-quake/internal/record"
)

// Report is what report.json holds: a summary plus one entry per delivery.
type Report struct {
	Summary    Summary           `json:"summary"`
	Deliveries []record.Delivery `json:"deliveries"`
}

// Summary is the run's totals.
type Summary struct {
	RunID      string        `json:"run_id"`
	Name       string        `json:"name,omitempty"`
	Command    string        `json:"command"`
	ReplayOf   string        `json:"replay_of,omitempty"`
	Seed       int64         `json:"seed"`
	Forward    string        `json:"forward"`
	StartedAt  time.Time     `json:"started_at"`
	EndedAt    *time.Time    `json:"ended_at,omitempty"`
	DurationMS int64         `json:"duration_ms"`
	Received   int           `json:"received"`
	Deliveries int           `json:"deliveries"`
	Duplicated int           `json:"duplicated_events"`
	ExtraCopy  int           `json:"extra_copies"`
	Reordered  int           `json:"reordered_events"`
	Delayed    int           `json:"delayed_events"`
	AvgDelayMS int64         `json:"avg_delay_ms"`
	Stale      int           `json:"stale_events"`
	Retries    int           `json:"provider_retries"`
	Cancelled  int           `json:"cancelled"`
	Responses  []OutcomeLine `json:"responses"`
}

// OutcomeLine counts deliveries with one outcome, and for failures, which events.
type OutcomeLine struct {
	Outcome string       `json:"outcome"`
	Count   int          `json:"count"`
	Events  []EventCount `json:"events,omitempty"`
}

// EventCount is how many deliveries of one event had a given outcome.
type EventCount struct {
	ID    string `json:"id"`
	Type  string `json:"type"`
	Count int    `json:"count"`
}

var outcomeOrder = []string{"2xx", "3xx", "4xx", "5xx", "timeout", "error"}

// Load builds the report of the run in dir.
func Load(dir string) (Report, error) {
	meta, err := record.ReadMeta(dir)
	if err != nil {
		return Report{}, fmt.Errorf("read run: %w", err)
	}
	received, err := record.CountEvents(dir)
	if err != nil {
		return Report{}, err
	}
	ds, err := record.ReadDeliveries(dir)
	if err != nil {
		return Report{}, err
	}
	return Build(meta, received, ds), nil
}

// Build computes a report from a run's records.
func Build(meta record.Meta, received int, ds []record.Delivery) Report {
	s := Summary{
		RunID: meta.RunID, Name: meta.Name, Command: meta.Command, ReplayOf: meta.ReplayOf, Seed: meta.Seed,
		Forward: meta.Forward, StartedAt: meta.StartedAt, EndedAt: meta.EndedAt, Received: received,
	}
	if meta.EndedAt != nil {
		s.DurationMS = meta.EndedAt.Sub(meta.StartedAt).Milliseconds()
	}

	type evKey struct{ seq int }
	dupCopies := map[evKey]int{}
	reordered := map[evKey]bool{}
	delays := map[evKey]int64{}
	stale := map[evKey]bool{}
	byOutcome := map[string]int{}
	failed := map[string]map[evKey]*EventCount{}
	failedOrder := map[string][]evKey{}

	for _, d := range ds {
		k := evKey{d.Seq}
		if d.Outcome == record.OutcomeCancelled {
			s.Cancelled++
			continue
		}
		s.Deliveries++
		if d.Attempt > 1 {
			s.Retries++
		}
		for _, f := range d.Faults {
			switch f {
			case "duplicate":
				dupCopies[k] = d.Copies
			case "reordered":
				reordered[k] = true
			case "delayed":
				delays[k] = d.DelayMS
			case "stale":
				stale[k] = true
			}
		}
		byOutcome[d.Outcome]++
		if d.Outcome != "2xx" {
			if failed[d.Outcome] == nil {
				failed[d.Outcome] = map[evKey]*EventCount{}
			}
			ec := failed[d.Outcome][k]
			if ec == nil {
				ec = &EventCount{ID: d.EventID, Type: d.Type}
				failed[d.Outcome][k] = ec
				failedOrder[d.Outcome] = append(failedOrder[d.Outcome], k)
			}
			ec.Count++
		}
	}

	s.Duplicated = len(dupCopies)
	for _, n := range dupCopies {
		s.ExtraCopy += n - 1
	}
	s.Reordered = len(reordered)
	s.Delayed = len(delays)
	s.Stale = len(stale)
	if len(delays) > 0 {
		var sum int64
		for _, ms := range delays {
			sum += ms
		}
		s.AvgDelayMS = sum / int64(len(delays))
	}

	known := map[string]bool{}
	outcomes := append([]string(nil), outcomeOrder...)
	for _, o := range outcomeOrder {
		known[o] = true
	}
	var extra []string
	for o := range byOutcome {
		if !known[o] {
			extra = append(extra, o)
		}
	}
	sort.Strings(extra)
	for _, o := range append(outcomes, extra...) {
		if byOutcome[o] == 0 {
			continue
		}
		line := OutcomeLine{Outcome: o, Count: byOutcome[o]}
		for _, k := range failedOrder[o] {
			line.Events = append(line.Events, *failed[o][k])
		}
		// Most affected events first; stable keeps arrival order for ties.
		sort.SliceStable(line.Events, func(i, j int) bool { return line.Events[i].Count > line.Events[j].Count })
		s.Responses = append(s.Responses, line)
	}

	if ds == nil {
		ds = []record.Delivery{}
	}
	return Report{Summary: s, Deliveries: ds}
}

// Write saves the report as report.json in dir.
func Write(dir string, r Report) error {
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "report.json"), append(data, '\n'), 0o644)
}

// maxListed is how many failing events an outcome line names.
const maxListed = 5

// Text renders the summary for the terminal.
func Text(s Summary) string {
	var b strings.Builder
	title := "hook-quake " + s.Command
	if s.Name != "" {
		title += " " + s.Name
	}
	if s.ReplayOf != "" {
		title += " of " + s.ReplayOf
	}
	dur := "unfinished"
	if s.EndedAt != nil {
		dur = clock(time.Duration(s.DurationMS) * time.Millisecond)
	}
	fmt.Fprintf(&b, "%s  run=%s  seed=%d  duration=%s\n\n", title, s.RunID, s.Seed, dur)

	row := func(label, value string) { fmt.Fprintf(&b, "%-26s %s\n", label, value) }
	row("Received from provider", plural(s.Received, "event"))
	row("Delivered to app", plural(s.Deliveries, "delivery"))
	row("  duplicated", plural(s.Duplicated, "event")+fmt.Sprintf("  (+%s)", plural(s.ExtraCopy, "copy")))
	row("  reordered", plural(s.Reordered, "event"))
	row("  delayed (avg)", fmt.Sprintf("%s  (%s)", seconds(s.AvgDelayMS), plural(s.Delayed, "event")))
	if s.Stale > 0 {
		row("  stale (past tolerance)", plural(s.Stale, "event"))
	}
	row("  provider retries", fmt.Sprint(s.Retries))
	if s.Cancelled > 0 {
		row("  cancelled at stop", plural(s.Cancelled, "delivery"))
	}

	if len(s.Responses) > 0 {
		b.WriteString("\nApp responses\n")
		for _, o := range s.Responses {
			value := fmt.Sprint(o.Count)
			if len(o.Events) > 0 {
				value = fmt.Sprintf("%-4d", o.Count)
				var names []string
				for i, e := range o.Events {
					if i == maxListed {
						names = append(names, fmt.Sprintf("+%d more", len(o.Events)-maxListed))
						break
					}
					name := e.ID
					if e.Type != "" && e.Type != "-" {
						name += " (" + e.Type + ")"
					}
					names = append(names, fmt.Sprintf("%s x%d", name, e.Count))
				}
				value += "  " + strings.Join(names, ", ")
			}
			row("  "+o.Outcome, value)
		}
	}

	fmt.Fprintf(&b, "\nReplay     hook-quake replay %s\n", s.RunID)
	return b.String()
}

func plural(n int, word string) string {
	if n == 1 {
		return "1 " + word
	}
	switch {
	case strings.HasSuffix(word, "y"):
		return fmt.Sprintf("%d %sies", n, strings.TrimSuffix(word, "y"))
	default:
		return fmt.Sprintf("%d %ss", n, word)
	}
}

func seconds(ms int64) string {
	return fmt.Sprintf("%.1fs", float64(ms)/1000)
}

// clock formats a duration as 00:02:14.
func clock(d time.Duration) string {
	d = d.Round(time.Second)
	h := d / time.Hour
	m := (d % time.Hour) / time.Minute
	sec := (d % time.Minute) / time.Second
	return fmt.Sprintf("%02d:%02d:%02d", h, m, sec)
}

// Compare renders a before/after table of two runs, e.g. a run and its replay.
func Compare(before, after Summary) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Compared with run %s\n", before.RunID)
	fmt.Fprintf(&b, "%-26s %-8s %s\n", "", "before", "after")
	row := func(label string, x, y int) {
		mark := ""
		if x != y {
			mark = "  " + arrow(x, y)
		}
		fmt.Fprintf(&b, "  %-24s %-8d %d%s\n", label, x, y, mark)
	}
	row("deliveries", before.Deliveries, after.Deliveries)

	counts := func(s Summary) map[string]int {
		m := map[string]int{}
		for _, o := range s.Responses {
			m[o.Outcome] = o.Count
		}
		return m
	}
	bc, ac := counts(before), counts(after)
	seen := map[string]bool{}
	var outcomes []string
	for _, s := range []Summary{before, after} {
		for _, o := range s.Responses {
			if !seen[o.Outcome] {
				seen[o.Outcome] = true
				outcomes = append(outcomes, o.Outcome)
			}
		}
	}
	rank := map[string]int{}
	for i, o := range outcomeOrder {
		rank[o] = i + 1
	}
	sort.SliceStable(outcomes, func(i, j int) bool {
		ri, rj := rank[outcomes[i]], rank[outcomes[j]]
		if ri == 0 {
			ri = len(outcomeOrder) + 1
		}
		if rj == 0 {
			rj = len(outcomeOrder) + 1
		}
		return ri < rj
	})
	for _, o := range outcomes {
		row(o, bc[o], ac[o])
	}
	row("provider retries", before.Retries, after.Retries)
	return b.String()
}

func arrow(x, y int) string {
	if y < x {
		return fmt.Sprintf("(-%d)", x-y)
	}
	return fmt.Sprintf("(+%d)", y-x)
}
