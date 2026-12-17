package cli

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const scenarioYAML = `version: 1
name: payments-bad-day
seed: 42
listen:
  port: 4401
forward:
  url: http://localhost:8000/webhooks
faults:
  duplicate:
    probability: 0.3
  reorder:
    window: 5s
  retry:
    on_status: ["5xx", "timeout"]
    backoff: [5s, 30s]
rules:
  - match:
      json_path: $.type
      equals: payment_intent.succeeded
    faults:
      duplicate:
        probability: 1.0
`

func execute(t *testing.T, args ...string) (string, error) {
	t.Helper()
	root := NewRoot()
	var out bytes.Buffer
	root.SetOut(&out)
	root.SetErr(&out)
	root.SetArgs(args)
	err := root.Execute()
	return out.String(), err
}

func writeScenario(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "bad-day.yaml")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestRunCheck(t *testing.T) {
	path := writeScenario(t, scenarioYAML)
	out, err := execute(t, "run", path, "--check")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		path + ": ok",
		"  name          payments-bad-day",
		"  seed          42",
		"  receiving on  http://localhost:4401",
		"  forwarding to http://localhost:8000/webhooks",
		"  faults        duplicate 0.3 (+1-2 copies, 0-2s apart) · reorder 5s · retry 5s,30s on 5xx,timeout · 1 rule",
		`  rule 1        $.type == "payment_intent.succeeded"`,
	} {
		if !strings.Contains(out, want+"\n") {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}
}

func TestRunCheckOverrides(t *testing.T) {
	path := writeScenario(t, scenarioYAML)
	out, err := execute(t, "run", path, "--check", "--seed", "7", "--port", "5000", "--forward", "http://127.0.0.1:9/x")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"7 (from --seed)", "http://localhost:5000", "forwarding to http://127.0.0.1:9/x"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}
	if _, err := execute(t, "run", path, "--check", "--forward", "nope"); err == nil {
		t.Error("bad --forward accepted")
	}
}

func TestRunInvalidScenario(t *testing.T) {
	path := writeScenario(t, "version: 1\nforward:\n  url: http://x\nfaults:\n  duplicate:\n    probability: 3\n")
	_, err := execute(t, "run", path, "--check")
	if err == nil || !strings.Contains(err.Error(), path+":6: faults.duplicate.probability: want a number from 0 to 1") {
		t.Errorf("err = %v", err)
	}
	if _, err := execute(t, "run", filepath.Join(t.TempDir(), "missing.yaml")); err == nil {
		t.Error("missing file accepted")
	}
}
