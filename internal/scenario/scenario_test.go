package scenario

import (
	"errors"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/leogzz0/hook-quake/internal/config"
	"github.com/leogzz0/hook-quake/internal/deliver"
	"github.com/leogzz0/hook-quake/internal/event"
)

// readmeScenario returns the first ```yaml block of the README.
func readmeScenario(t *testing.T) []byte {
	t.Helper()
	data, err := os.ReadFile("../../README.md")
	if err != nil {
		t.Fatal(err)
	}
	// Git on Windows may check the README out with CRLF line endings.
	text := strings.ReplaceAll(string(data), "\r\n", "\n")
	_, rest, ok := strings.Cut(text, "```yaml\n")
	if !ok {
		t.Fatal("README has no yaml block")
	}
	block, _, _ := strings.Cut(rest, "```")
	return []byte(block)
}

func TestReadmeExample(t *testing.T) {
	s, err := Parse("payments-bad-day.yaml", readmeScenario(t))
	if err != nil {
		t.Fatal(err)
	}
	if s.Name != "payments-bad-day" || s.Seed == nil || *s.Seed != 42 || s.Port != 4400 {
		t.Errorf("header = %q %v %d", s.Name, s.Seed, s.Port)
	}
	if s.Forward != "http://localhost:8000/webhooks" || s.Timeout != 10*time.Second {
		t.Errorf("forward = %q %v", s.Forward, s.Timeout)
	}
	f := s.Faults
	if f.Dup != 0.3 || f.DupCount != (config.IntRange{Min: 1, Max: 2}) ||
		f.DupSpacing != (config.DurationRange{Max: 2 * time.Second}) ||
		f.Delay != (config.DurationRange{Max: 3 * time.Second}) {
		t.Errorf("faults = %+v", f)
	}
	if s.ReorderWindow != 5*time.Second {
		t.Errorf("reorder = %v", s.ReorderWindow)
	}
	wantOn := map[deliver.Outcome]bool{deliver.Outcome5xx: true, deliver.OutcomeTimeout: true}
	if !s.Retry || !reflect.DeepEqual(s.RetryOn, wantOn) ||
		!reflect.DeepEqual(s.Backoff, []time.Duration{5 * time.Second, 30 * time.Second, 2 * time.Minute}) {
		t.Errorf("retry = %v %v %v", s.Retry, s.RetryOn, s.Backoff)
	}
	if len(s.Rules) != 1 || s.Rules[0].PathText != "$.type" || s.Rules[0].Equals != "payment_intent.succeeded" {
		t.Fatalf("rules = %+v", s.Rules)
	}

	match := ev(`{"id":"evt_1","type":"payment_intent.succeeded"}`)
	other := ev(`{"id":"evt_2","type":"invoice.paid"}`)
	if got := s.FaultsFor(match); got.Dup != 1.0 || got.Delay != f.Delay || got.DupCount != f.DupCount {
		t.Errorf("matching event faults = %+v", got)
	}
	if got := s.FaultsFor(other); got != f {
		t.Errorf("other event faults = %+v, want base %+v", got, f)
	}
}

func ev(body string) *event.Event {
	return event.New(1, time.Time{}, http.MethodPost, "/", http.Header{}, []byte(body))
}

func TestMinimalScenarioDefaults(t *testing.T) {
	s, err := Parse("dir/my-scenario.yml", []byte("version: 1\nforward:\n  url: http://localhost:8000/hooks\n"))
	if err != nil {
		t.Fatal(err)
	}
	if s.Name != "my-scenario" || s.Seed != nil || s.Port != 4400 || s.Timeout != 10*time.Second {
		t.Errorf("defaults = %+v", s)
	}
	if s.Faults.Dup != 0 || !s.Faults.Delay.IsZero() || s.ReorderWindow != 0 {
		t.Errorf("faults should be off: %+v", s.Faults)
	}
	if !s.Retry || len(s.Backoff) != 3 || !s.RetryOn[deliver.Outcome4xx] {
		t.Errorf("retry defaults = %v %v %v", s.Retry, s.Backoff, s.RetryOn)
	}
}

func problems(t *testing.T, yaml string) []string {
	t.Helper()
	_, err := Parse("s.yaml", []byte(yaml))
	var se *Error
	if !errors.As(err, &se) {
		t.Fatalf("want *Error, got %v", err)
	}
	return strings.Split(strings.TrimPrefix(se.Error(), "invalid scenario:\n  "), "\n  ")
}

func TestErrors(t *testing.T) {
	tests := []struct {
		name, yaml string
		want       []string
	}{
		{"empty", "", []string{"s.yaml: file is empty"}},
		{"missing required", "name: x\n", []string{
			"s.yaml: version: required; use version: 1",
			"s.yaml: forward.url: required: your app's webhook URL",
		}},
		{"bad values, all reported", `version: 1
forward:
  url: localhost:8000
  timeout: soon
listen:
  port: 99999
seed: abc
faults:
  duplicate:
    probability: 1.5
    extra_copies: 0
  delay:
    range: 5-1s
  reorder:
    window: 1-5s
  retry:
    on_status: [5xx, 429]
    backoff: [5s, later]
`, []string{
			`s.yaml:3: forward.url: want an http:// or https:// URL, got "localhost:8000"`,
			`s.yaml:4: forward.timeout: want a duration like 5s or 2m, got "soon"`,
			`s.yaml:6: listen.port: want a port from 1 to 65535, got "99999"`,
			`s.yaml:7: seed: want an integer, got "abc"`,
			`s.yaml:10: faults.duplicate.probability: want a number from 0 to 1, got "1.5"`,
			`s.yaml:11: faults.duplicate.extra_copies: want at least 1 extra copy`,
			`s.yaml:13: faults.delay.range: want a duration like 2s or a range like 0-3s, got "5-1s"`,
			`s.yaml:15: faults.reorder.window: want a duration like 5s or 2m, got "1-5s"`,
			`s.yaml:17: faults.retry.on_status[1]: unknown status "429"; use 3xx, 4xx, 5xx, timeout, error or non-2xx`,
			`s.yaml:18: faults.retry.backoff[1]: want a duration like 5s or 2m, got "later"`,
		}},
		{"unknown field, plus other problems", "version: 1\nforward:\n  url: localhost\nfaults:\n  duplicate:\n    probabilty: 0.3\n", []string{
			`s.yaml:3: forward.url: want an http:// or https:// URL, got "localhost"`,
			`s.yaml:6: unknown field "probabilty"`,
		}},
		{"bad stale", `version: 1
forward: {url: http://x}
faults:
  stale: {probability: often, tolerance: 0s}
rules:
  - match: {json_path: $.type, equals: a}
    faults: {stale: {tolerance: 1m}}
`, []string{
			`s.yaml:4: faults.stale.probability: want a number from 0 to 1, got "often"`,
			`s.yaml:4: faults.stale.tolerance: must be positive`,
			`s.yaml:7: rules[0].faults.stale.tolerance: tolerance applies to the whole run; set it in the top-level faults`,
		}},
		{"wrong version", "version: 2\nforward: {url: http://x}\n", []string{
			`s.yaml:1: version: unsupported version "2"; this hook-quake reads version 1`,
		}},
		{"map where a value goes", "version: 1\nforward:\n  url: {a: b}\n", []string{
			"s.yaml:3: want a single value, not a list or map",
		}},
		{"bad rules", `version: 1
forward: {url: http://x}
rules:
  - match: {json_path: "$.items[0].type", equals: a}
    faults: {duplicate: {probability: 2}}
  - match: {equals: b}
    faults: {reorder: {window: 5s}}
  - match: {json_path: type, equals: c}
`, []string{
			`s.yaml:4: rules[0].match.json_path: path "$.items[0].type": only dotted paths like $.data.object.status are supported`,
			`s.yaml:5: rules[0].faults.duplicate.probability: want a number from 0 to 1, got "2"`,
			`s.yaml:6: rules[1].match.json_path: required, e.g. json_path: $.type`,
			`s.yaml:6: rules[1].faults.reorder: reorder applies to the whole run; set it in the top-level faults`,
			`s.yaml:8: rules[2].match.json_path: path "type" must start with $. like $.type`,
			`s.yaml:8: rules[2].faults: required: the faults to apply to matching events`,
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := problems(t, tt.yaml); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("got:\n  %s\nwant:\n  %s", strings.Join(got, "\n  "), strings.Join(tt.want, "\n  "))
			}
		})
	}
}

func TestRulesApplyInOrder(t *testing.T) {
	s, err := Parse("s.yaml", []byte(`version: 1
forward: {url: http://x}
faults:
  duplicate: {probability: 0.1}
  delay: {range: 1s}
rules:
  - match: {json_path: $.type, equals: payment.created}
    faults: {duplicate: {probability: 0.5, extra_copies: 3}}
  - match: {json_path: $.data.object.livemode, equals: "false"}
    faults: {duplicate: {probability: 0.9}}
  - match: {json_path: $.id, equals: "12345678901234567890"}
    faults: {delay: {range: 0s}}
`))
	if err != nil {
		t.Fatal(err)
	}
	both := s.FaultsFor(ev(`{"id":12345678901234567890,"type":"payment.created","data":{"object":{"livemode":false}}}`))
	if both.Dup != 0.9 || both.DupCount.Max != 3 || !both.Delay.IsZero() {
		t.Errorf("all three rules: %+v", both)
	}
	first := s.FaultsFor(ev(`{"type":"payment.created","data":{"object":{"livemode":true}}}`))
	if first.Dup != 0.5 || first.Delay.Max != time.Second {
		t.Errorf("first rule only: %+v", first)
	}
	for _, body := range []string{`{"type":"other"}`, `not json`, `{"data":"x"}`, `{"type":{"nested":1}}`} {
		if got := s.FaultsFor(ev(body)); got != s.Faults {
			t.Errorf("%s: %+v, want base faults", body, got)
		}
	}
}

func TestParsePath(t *testing.T) {
	got, err := ParsePath("$.data.object.status")
	if err != nil || !reflect.DeepEqual(got, []string{"data", "object", "status"}) {
		t.Errorf("ParsePath = %v, %v", got, err)
	}
	for _, bad := range []string{"$", "type", "$.a..b", "$.a[0]", "$..a", "$.*"} {
		if _, err := ParsePath(bad); err == nil {
			t.Errorf("ParsePath(%q) accepted", bad)
		}
	}
}

func TestEmptyBackoffDisablesRetries(t *testing.T) {
	s, err := Parse("s.yaml", []byte("version: 1\nforward: {url: http://x}\nfaults:\n  retry:\n    backoff: []\n"))
	if err != nil {
		t.Fatal(err)
	}
	if len(s.Backoff) != 0 {
		t.Errorf("backoff = %v, want none", s.Backoff)
	}
}

func TestStale(t *testing.T) {
	s, err := Parse("s.yaml", []byte(`version: 1
forward: {url: http://x}
faults:
  stale: {probability: 0.1, tolerance: 3m}
rules:
  - match: {json_path: $.type, equals: invoice.paid}
    faults: {stale: {probability: on}}
`))
	if err != nil {
		t.Fatal(err)
	}
	if s.Faults.Stale != 0.1 || s.Faults.Tolerance != 3*time.Minute {
		t.Errorf("faults = %+v", s.Faults)
	}
	got := s.FaultsFor(ev(`{"type":"invoice.paid"}`))
	if got.Stale != 1 || got.Tolerance != 3*time.Minute {
		t.Errorf("rule faults = %+v", got)
	}
	if rf := s.RuleFaults(); len(rf) != 1 || rf[0] != got {
		t.Errorf("RuleFaults = %+v", rf)
	}

	def, err := Parse("s.yaml", []byte("version: 1\nforward: {url: http://x}\n"))
	if err != nil {
		t.Fatal(err)
	}
	if def.Faults.Stale != 0 || def.Faults.Tolerance != 5*time.Minute {
		t.Errorf("default stale = %+v", def.Faults)
	}
}
