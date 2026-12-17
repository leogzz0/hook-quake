// Package scenario loads and validates scenario files (version 1).
//
//	version: 1
//	name: payments-bad-day
//	seed: 42
//	listen:  { port: 4400 }
//	forward: { url: http://localhost:8000/webhooks, timeout: 10s }
//	faults:
//	  duplicate: { probability: 0.3, extra_copies: 1-2, spacing: 0-2s }
//	  reorder:   { window: 5s }
//	  delay:     { range: 0-3s }
//	  retry:     { on_status: ["5xx", "timeout"], backoff: [5s, 30s, 2m] }
//	  stale:     { probability: 0.1, tolerance: 5m }
//	rules:
//	  - match:  { json_path: $.type, equals: payment_intent.succeeded }
//	    faults: { duplicate: { probability: 1.0 } }
package scenario

import (
	"bytes"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/leogzz0/hook-quake/internal/config"
	"github.com/leogzz0/hook-quake/internal/deliver"
	"github.com/leogzz0/hook-quake/internal/fault"
	"github.com/leogzz0/hook-quake/internal/pipeline"
)

// Scenario is a validated scenario file.
type Scenario struct {
	Path    string
	Name    string
	Seed    *int64 // nil: pick a random seed at start
	Port    int
	Forward string
	Timeout time.Duration

	Faults        fault.Config
	ReorderWindow time.Duration
	Retry         bool
	RetryOn       map[deliver.Outcome]bool
	Backoff       []time.Duration

	Rules []Rule
}

// Load reads and validates a scenario file.
func Load(path string) (*Scenario, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return Parse(path, data)
}

// Parse validates a scenario. path is used for error messages and the default name.
func Parse(path string, data []byte) (*Scenario, error) {
	var f file
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	v := &validator{file: path}
	if err := dec.Decode(&f); err != nil {
		var te *yaml.TypeError
		if !errors.As(err, &te) {
			return nil, decodeError(path, err) // not YAML at all: nothing more to check
		}
		// Unknown fields and wrong shapes: yaml.v3 decoded everything else,
		// so keep validating and report every problem at once.
		v.problems = append(v.problems, decodeError(path, err).(*Error).Problems...)
	}
	s := v.scenario(&f)
	s.Path = path
	if len(v.problems) > 0 {
		// Report in file order; problems without a line keep their place at the top.
		sort.SliceStable(v.problems, func(i, j int) bool { return v.problems[i].Line < v.problems[j].Line })
		return nil, &Error{File: path, Problems: v.problems}
	}
	return s, nil
}

// --- YAML shape -------------------------------------------------------------

// scalar is a leaf value with its line, so errors can point at it.
type scalar struct {
	Value string
	Line  int
}

func (s *scalar) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind != yaml.ScalarNode {
		return fmt.Errorf("line %d: want a single value, not a list or map", n.Line)
	}
	s.Value, s.Line = n.Value, n.Line
	return nil
}

type file struct {
	Version *scalar      `yaml:"version"`
	Name    *scalar      `yaml:"name"`
	Seed    *scalar      `yaml:"seed"`
	Listen  *listenYAML  `yaml:"listen"`
	Forward *forwardYAML `yaml:"forward"`
	Faults  *faultsYAML  `yaml:"faults"`
	Rules   []ruleYAML   `yaml:"rules"`
}

type listenYAML struct {
	Port *scalar `yaml:"port"`
}

type forwardYAML struct {
	URL     *scalar `yaml:"url"`
	Timeout *scalar `yaml:"timeout"`
}

type faultsYAML struct {
	Duplicate *duplicateYAML `yaml:"duplicate"`
	Reorder   *reorderYAML   `yaml:"reorder"`
	Delay     *delayYAML     `yaml:"delay"`
	Retry     *retryYAML     `yaml:"retry"`
	Stale     *staleYAML     `yaml:"stale"`
}

type staleYAML struct {
	Probability *scalar `yaml:"probability"`
	Tolerance   *scalar `yaml:"tolerance"`
}

type duplicateYAML struct {
	Probability *scalar `yaml:"probability"`
	ExtraCopies *scalar `yaml:"extra_copies"`
	Spacing     *scalar `yaml:"spacing"`
}

type reorderYAML struct {
	Window *scalar `yaml:"window"`
}

type delayYAML struct {
	Range *scalar `yaml:"range"`
}

type retryYAML struct {
	Enabled  *scalar   `yaml:"enabled"`
	OnStatus *[]scalar `yaml:"on_status"`
	Backoff  *[]scalar `yaml:"backoff"`
}

type ruleYAML struct {
	Match  *matchYAML  `yaml:"match"`
	Faults *faultsYAML `yaml:"faults"`
}

type matchYAML struct {
	JSONPath *scalar `yaml:"json_path"`
	Equals   *scalar `yaml:"equals"`
}

// --- errors -----------------------------------------------------------------

// Problem is one thing wrong with a scenario.
type Problem struct {
	Line  int // 0 if unknown
	Field string
	Msg   string
}

// Error lists every problem found in a scenario file.
type Error struct {
	File     string
	Problems []Problem
}

func (e *Error) Error() string {
	lines := make([]string, len(e.Problems))
	for i, p := range e.Problems {
		loc := e.File
		if p.Line > 0 {
			loc += ":" + strconv.Itoa(p.Line)
		}
		if p.Field != "" {
			lines[i] = fmt.Sprintf("%s: %s: %s", loc, p.Field, p.Msg)
		} else {
			lines[i] = fmt.Sprintf("%s: %s", loc, p.Msg)
		}
	}
	return "invalid scenario:\n  " + strings.Join(lines, "\n  ")
}

var (
	lineRe    = regexp.MustCompile(`^line (\d+): (.*)$`)
	unknownRe = regexp.MustCompile(`^field (\S+) not found in type \S+$`)
)

// decodeError turns yaml.v3 errors into Problems with friendlier wording.
func decodeError(path string, err error) error {
	var te *yaml.TypeError
	if !errors.As(err, &te) {
		msg := strings.TrimPrefix(err.Error(), "yaml: ")
		if m := lineRe.FindStringSubmatch(msg); m != nil {
			n, _ := strconv.Atoi(m[1])
			return &Error{File: path, Problems: []Problem{{Line: n, Msg: m[2]}}}
		}
		if err.Error() == "EOF" {
			msg = "file is empty"
		}
		return &Error{File: path, Problems: []Problem{{Msg: msg}}}
	}
	var ps []Problem
	for _, e := range te.Errors {
		p := Problem{Msg: e}
		if m := lineRe.FindStringSubmatch(e); m != nil {
			p.Line, _ = strconv.Atoi(m[1])
			p.Msg = m[2]
			if u := unknownRe.FindStringSubmatch(p.Msg); u != nil {
				p.Msg = fmt.Sprintf("unknown field %q", u[1])
			}
		}
		ps = append(ps, p)
	}
	return &Error{File: path, Problems: ps}
}

// --- validation -------------------------------------------------------------

type validator struct {
	file     string
	problems []Problem
}

func (v *validator) bad(s *scalar, field, format string, args ...any) {
	line := 0
	if s != nil {
		line = s.Line
	}
	v.problems = append(v.problems, Problem{Line: line, Field: field, Msg: fmt.Sprintf(format, args...)})
}

func (v *validator) scenario(f *file) *Scenario {
	s := &Scenario{
		Port:    4400,
		Timeout: 10 * time.Second,
		Faults: fault.Config{
			DupCount:   config.IntRange{Min: 1, Max: 2},
			DupSpacing: config.DurationRange{Max: 2 * time.Second},
			Tolerance:  fault.DefaultTolerance,
		},
		Retry:   true,
		RetryOn: pipeline.RetryOnNon2xx,
		Backoff: pipeline.DefaultBackoff,
	}

	switch {
	case f.Version == nil:
		v.bad(nil, "version", "required; use version: 1")
	case f.Version.Value != "1":
		v.bad(f.Version, "version", "unsupported version %q; this hook-quake reads version 1", f.Version.Value)
	}

	s.Name = strings.TrimSuffix(filepath.Base(v.file), filepath.Ext(v.file))
	if f.Name != nil && strings.TrimSpace(f.Name.Value) != "" {
		s.Name = strings.TrimSpace(f.Name.Value)
	}

	if f.Seed != nil {
		n, err := strconv.ParseInt(f.Seed.Value, 10, 64)
		if err != nil {
			v.bad(f.Seed, "seed", "want an integer, got %q", f.Seed.Value)
		} else {
			s.Seed = &n
		}
	}

	if f.Listen != nil && f.Listen.Port != nil {
		n, err := strconv.Atoi(f.Listen.Port.Value)
		if err != nil || n < 1 || n > 65535 {
			v.bad(f.Listen.Port, "listen.port", "want a port from 1 to 65535, got %q", f.Listen.Port.Value)
		} else {
			s.Port = n
		}
	}

	if f.Forward == nil || f.Forward.URL == nil {
		v.bad(nil, "forward.url", "required: your app's webhook URL")
	} else {
		s.Forward = f.Forward.URL.Value
		if !isHTTPURL(s.Forward) {
			v.bad(f.Forward.URL, "forward.url", "want an http:// or https:// URL, got %q", s.Forward)
		}
	}
	if f.Forward != nil && f.Forward.Timeout != nil {
		if d, ok := v.duration(f.Forward.Timeout, "forward.timeout"); ok {
			if d <= 0 {
				v.bad(f.Forward.Timeout, "forward.timeout", "must be positive")
			} else {
				s.Timeout = d
			}
		}
	}

	if f.Faults != nil {
		v.eventFaults(f.Faults, "faults").Apply(&s.Faults)
		if r := f.Faults.Reorder; r != nil && r.Window != nil {
			if d, ok := v.duration(r.Window, "faults.reorder.window"); ok {
				s.ReorderWindow = d
			}
		}
		if r := f.Faults.Retry; r != nil {
			v.retry(r, s)
		}
		if st := f.Faults.Stale; st != nil && st.Tolerance != nil {
			if d, ok := v.duration(st.Tolerance, "faults.stale.tolerance"); ok {
				if d <= 0 {
					v.bad(st.Tolerance, "faults.stale.tolerance", "must be positive")
				} else {
					s.Faults.Tolerance = d
				}
			}
		}
	}

	for i, r := range f.Rules {
		if rule, ok := v.rule(r, fmt.Sprintf("rules[%d]", i)); ok {
			s.Rules = append(s.Rules, rule)
		}
	}
	return s
}

// eventFaults reads duplicate and delay settings, which rules may also set.
func (v *validator) eventFaults(f *faultsYAML, prefix string) Overrides {
	var o Overrides
	if d := f.Duplicate; d != nil {
		if d.Probability != nil {
			if p, err := config.ParseProbability(d.Probability.Value); err != nil {
				v.bad(d.Probability, prefix+".duplicate.probability", "want a number from 0 to 1, got %q", d.Probability.Value)
			} else {
				o.Dup = &p
			}
		}
		if d.ExtraCopies != nil {
			r, err := config.ParseIntRange(d.ExtraCopies.Value)
			switch {
			case err != nil:
				v.bad(d.ExtraCopies, prefix+".duplicate.extra_copies", "want a count like 2 or a range like 1-3, got %q", d.ExtraCopies.Value)
			case r.Max < 1:
				v.bad(d.ExtraCopies, prefix+".duplicate.extra_copies", "want at least 1 extra copy")
			default:
				o.DupCount = &r
			}
		}
		if d.Spacing != nil {
			if r, ok := v.durationRange(d.Spacing, prefix+".duplicate.spacing"); ok {
				o.DupSpacing = &r
			}
		}
	}
	if st := f.Stale; st != nil && st.Probability != nil {
		if p, err := parseStale(st.Probability.Value); err != nil {
			v.bad(st.Probability, prefix+".stale.probability", "want a number from 0 to 1, got %q", st.Probability.Value)
		} else {
			o.Stale = &p
		}
	}
	if d := f.Delay; d != nil && d.Range != nil {
		if r, ok := v.durationRange(d.Range, prefix+".delay.range"); ok {
			o.Delay = &r
		}
	}
	return o
}

var retryOutcomes = map[string][]deliver.Outcome{
	"non-2xx": {deliver.Outcome3xx, deliver.Outcome4xx, deliver.Outcome5xx, deliver.OutcomeTimeout, deliver.OutcomeError},
	"3xx":     {deliver.Outcome3xx},
	"4xx":     {deliver.Outcome4xx},
	"5xx":     {deliver.Outcome5xx},
	"timeout": {deliver.OutcomeTimeout},
	"error":   {deliver.OutcomeError},
}

func (v *validator) retry(r *retryYAML, s *Scenario) {
	if r.Enabled != nil {
		switch strings.ToLower(r.Enabled.Value) {
		case "true", "yes", "on":
			s.Retry = true
		case "false", "no", "off":
			s.Retry = false
		default:
			v.bad(r.Enabled, "faults.retry.enabled", "want true or false, got %q", r.Enabled.Value)
		}
	}
	if r.OnStatus != nil {
		on := map[deliver.Outcome]bool{}
		for i, st := range *r.OnStatus {
			outs, ok := retryOutcomes[strings.ToLower(st.Value)]
			if !ok {
				v.bad(&st, fmt.Sprintf("faults.retry.on_status[%d]", i), "unknown status %q; use 3xx, 4xx, 5xx, timeout, error or non-2xx", st.Value)
				continue
			}
			for _, o := range outs {
				on[o] = true
			}
		}
		s.RetryOn = on
	}
	if r.Backoff != nil {
		s.Backoff = nil
		for i, b := range *r.Backoff {
			if d, ok := v.duration(&b, fmt.Sprintf("faults.retry.backoff[%d]", i)); ok {
				s.Backoff = append(s.Backoff, d)
			}
		}
	}
}

func (v *validator) rule(r ruleYAML, prefix string) (Rule, bool) {
	before := len(v.problems)
	var rule Rule

	var anchor *scalar // something with a line number, for errors about the rule as a whole
	if r.Match != nil {
		anchor = r.Match.JSONPath
		if anchor == nil {
			anchor = r.Match.Equals
		}
	}
	switch {
	case r.Match == nil || r.Match.JSONPath == nil:
		v.bad(anchor, prefix+".match.json_path", "required, e.g. json_path: $.type")
	default:
		path, err := ParsePath(r.Match.JSONPath.Value)
		if err != nil {
			v.bad(r.Match.JSONPath, prefix+".match.json_path", "%v", err)
		}
		rule.Path, rule.PathText = path, r.Match.JSONPath.Value
	}
	if r.Match == nil || r.Match.Equals == nil {
		v.bad(anchor, prefix+".match.equals", "required: the value to compare with")
	} else {
		rule.Equals = r.Match.Equals.Value
	}

	if r.Faults == nil {
		v.bad(anchor, prefix+".faults", "required: the faults to apply to matching events")
		return rule, false
	}
	if r.Faults.Reorder != nil {
		v.bad(anchor, prefix+".faults.reorder", "reorder applies to the whole run; set it in the top-level faults")
	}
	if r.Faults.Retry != nil {
		v.bad(anchor, prefix+".faults.retry", "retry applies to the whole run; set it in the top-level faults")
	}
	if r.Faults.Stale != nil && r.Faults.Stale.Tolerance != nil {
		v.bad(r.Faults.Stale.Tolerance, prefix+".faults.stale.tolerance", "tolerance applies to the whole run; set it in the top-level faults")
	}
	rule.Overrides = v.eventFaults(r.Faults, prefix+".faults")
	return rule, len(v.problems) == before
}

func (v *validator) duration(s *scalar, field string) (time.Duration, bool) {
	r, err := config.ParseDurationRange(s.Value)
	if err != nil || r.Min != r.Max {
		v.bad(s, field, "want a duration like 5s or 2m, got %q", s.Value)
		return 0, false
	}
	return r.Min, true
}

func (v *validator) durationRange(s *scalar, field string) (config.DurationRange, bool) {
	r, err := config.ParseDurationRange(s.Value)
	if err != nil {
		v.bad(s, field, "want a duration like 2s or a range like 0-3s, got %q", s.Value)
		return r, false
	}
	return r, true
}

// parseStale reads a probability, or on/true (1) and off/false (0).
func parseStale(s string) (float64, error) {
	switch strings.ToLower(s) {
	case "on", "true", "yes":
		return 1, nil
	case "off", "false", "no":
		return 0, nil
	}
	return config.ParseProbability(s)
}

func isHTTPURL(s string) bool {
	u, err := url.Parse(s)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != ""
}
