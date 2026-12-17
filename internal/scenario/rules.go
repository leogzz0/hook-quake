package scenario

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/leogzz0/hook-quake/internal/config"
	"github.com/leogzz0/hook-quake/internal/event"
	"github.com/leogzz0/hook-quake/internal/fault"
)

// Overrides are the per-event fault settings a scenario or rule sets.
// Nil fields are left as they are.
type Overrides struct {
	Dup        *float64
	DupCount   *config.IntRange
	DupSpacing *config.DurationRange
	Delay      *config.DurationRange
	Stale      *float64
}

// Apply writes the set fields into cfg.
func (o Overrides) Apply(cfg *fault.Config) {
	if o.Dup != nil {
		cfg.Dup = *o.Dup
	}
	if o.DupCount != nil {
		cfg.DupCount = *o.DupCount
	}
	if o.DupSpacing != nil {
		cfg.DupSpacing = *o.DupSpacing
	}
	if o.Delay != nil {
		cfg.Delay = *o.Delay
	}
	if o.Stale != nil {
		cfg.Stale = *o.Stale
	}
}

// Rule applies Overrides to events whose JSON value at Path equals Equals.
type Rule struct {
	Path      []string
	PathText  string
	Equals    string
	Overrides Overrides
}

// ParsePath parses a dotted JSON path such as $.type or $.data.object.status.
func ParsePath(s string) ([]string, error) {
	s = strings.TrimSpace(s)
	if s == "$" {
		return nil, fmt.Errorf("path %q selects the whole body; name a field, e.g. $.type", s)
	}
	if !strings.HasPrefix(s, "$.") {
		return nil, fmt.Errorf("path %q must start with $. like $.type", s)
	}
	if strings.ContainsAny(s, "[]*?@()") {
		return nil, fmt.Errorf("path %q: only dotted paths like $.data.object.status are supported", s)
	}
	parts := strings.Split(s[2:], ".")
	for _, p := range parts {
		if p == "" {
			return nil, fmt.Errorf("path %q has an empty segment", s)
		}
	}
	return parts, nil
}

// Matches reports whether the JSON body has Equals at Path. Numbers are
// compared as written in the body, booleans as true/false, null as null.
func (r Rule) Matches(doc any) bool {
	v, ok := lookup(doc, r.Path)
	if !ok {
		return false
	}
	switch x := v.(type) {
	case string:
		return x == r.Equals
	case json.Number:
		return x.String() == r.Equals
	case bool:
		return fmt.Sprint(x) == r.Equals
	case nil:
		return r.Equals == "null"
	default: // objects and arrays never match
		return false
	}
}

func lookup(doc any, path []string) (any, bool) {
	cur := doc
	for _, key := range path {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		if cur, ok = m[key]; !ok {
			return nil, false
		}
	}
	return cur, true
}

// RuleFaults returns each rule's fault settings applied on top of the
// scenario's, for checks that need the worst case over all events.
func (s *Scenario) RuleFaults() []fault.Config {
	out := make([]fault.Config, len(s.Rules))
	for i, r := range s.Rules {
		out[i] = s.Faults
		r.Overrides.Apply(&out[i])
	}
	return out
}

// FaultsFor returns the fault settings for e: the scenario's faults with every
// matching rule applied in order, so later rules win.
func (s *Scenario) FaultsFor(e *event.Event) fault.Config {
	cfg := s.Faults
	if len(s.Rules) == 0 {
		return cfg
	}
	dec := json.NewDecoder(bytes.NewReader(e.Body))
	dec.UseNumber() // keep numbers exactly as written: ids can exceed float precision
	var doc any
	if dec.Decode(&doc) != nil {
		return cfg
	}
	for _, r := range s.Rules {
		if r.Matches(doc) {
			r.Overrides.Apply(&cfg)
		}
	}
	return cfg
}
