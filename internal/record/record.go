// Package record stores runs on disk under .hook-quake/runs/<run-id>/.
//
// Layout of one run:
//
//	meta.json            run settings, seed, start and end time
//	events/000001.json   request metadata (method, path, headers, labels)
//	events/000001.body   request body, byte for byte
//	deliveries.jsonl     one line per delivery attempt
package record

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/leogzz0/hook-quake/internal/event"
)

// Meta describes a run.
type Meta struct {
	RunID     string         `json:"run_id"`
	Name      string         `json:"name,omitempty"`
	Command   string         `json:"command"`
	ReplayOf  string         `json:"replay_of,omitempty"`
	Seed      int64          `json:"seed"`
	Forward   string         `json:"forward"`
	StartedAt time.Time      `json:"started_at"`
	EndedAt   *time.Time     `json:"ended_at,omitempty"`
	Settings  map[string]any `json:"settings,omitempty"`
}

// EventMeta is the stored form of an event, without its body.
type EventMeta struct {
	Seq        int         `json:"seq"`
	ReceivedAt time.Time   `json:"received_at"`
	Method     string      `json:"method"`
	Path       string      `json:"path"`
	Header     http.Header `json:"header"`
	ID         string      `json:"id"`
	Type       string      `json:"type"`
	BodyFile   string      `json:"body_file"`
	BodySize   int         `json:"body_size"`
}

// Delivery is one attempt to deliver one copy of an event.
type Delivery struct {
	Seq       int       `json:"seq"`      // event sequence number
	EventID   string    `json:"event_id"` // display label
	Type      string    `json:"type"`
	Copy      int       `json:"copy"`    // 1-based copy number
	Copies    int       `json:"copies"`  // total copies of this event
	Attempt   int       `json:"attempt"` // 1 = first try, 2+ = retries
	OffsetMS  int64     `json:"offset_ms"`
	SentAt    time.Time `json:"sent_at"`
	Status    int       `json:"status"`
	Outcome   string    `json:"outcome"`
	LatencyMS int64     `json:"latency_ms"`
	Error     string    `json:"error,omitempty"`
	Faults    []string  `json:"faults,omitempty"` // e.g. "duplicate", "reordered", "delayed"
	DelayMS   int64     `json:"delay_ms,omitempty"`
}

// OutcomeCancelled marks a delivery that was still scheduled when the run stopped.
const OutcomeCancelled = "cancelled"

// Run is an open run being recorded. Its methods are safe for concurrent use.
type Run struct {
	Dir  string
	meta Meta

	mu         sync.Mutex
	deliveries *os.File
	closed     bool
}

// Create makes a new run directory under root with a fresh short run ID.
func Create(root string, meta Meta) (*Run, error) {
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, fmt.Errorf("create record dir: %w", err)
	}
	var dir string
	for i := 0; ; i++ {
		id, err := newID(i)
		if err != nil {
			return nil, err
		}
		dir = filepath.Join(root, id)
		err = os.Mkdir(dir, 0o755)
		if err == nil {
			meta.RunID = id
			break
		}
		if !errors.Is(err, os.ErrExist) || i > 50 {
			return nil, fmt.Errorf("create run dir: %w", err)
		}
	}
	if err := os.Mkdir(filepath.Join(dir, "events"), 0o755); err != nil {
		return nil, fmt.Errorf("create events dir: %w", err)
	}
	f, err := os.OpenFile(filepath.Join(dir, "deliveries.jsonl"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open deliveries log: %w", err)
	}
	r := &Run{Dir: dir, meta: meta, deliveries: f}
	if err := r.writeMeta(); err != nil {
		f.Close()
		return nil, err
	}
	return r, nil
}

// newID returns 4 hex characters, or 8 after many collisions.
func newID(attempt int) (string, error) {
	n := 2
	if attempt > 20 {
		n = 4
	}
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generate run id: %w", err)
	}
	return hex.EncodeToString(b), nil
}

// ID returns the run ID.
func (r *Run) ID() string { return r.meta.RunID }

// Meta returns a copy of the run's metadata.
func (r *Run) Meta() Meta {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.meta
}

// SaveEvent writes an event's metadata and body.
func (r *Run) SaveEvent(e *event.Event) error {
	base := fmt.Sprintf("%06d", e.Seq)
	bodyFile := base + ".body"
	if err := os.WriteFile(filepath.Join(r.Dir, "events", bodyFile), e.Body, 0o644); err != nil {
		return fmt.Errorf("save event body: %w", err)
	}
	m := EventMeta{
		Seq: e.Seq, ReceivedAt: e.ReceivedAt, Method: e.Method, Path: e.Path,
		Header: e.Header, ID: e.ID, Type: e.Type, BodyFile: bodyFile, BodySize: len(e.Body),
	}
	return writeJSON(filepath.Join(r.Dir, "events", base+".json"), m)
}

// AppendDelivery adds one line to deliveries.jsonl.
func (r *Run) AppendDelivery(d Delivery) error {
	line, err := json.Marshal(d)
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, err := r.deliveries.Write(append(line, '\n')); err != nil {
		return fmt.Errorf("append delivery: %w", err)
	}
	return nil
}

// Close marks the run as ended and closes its files. Calling it again does nothing.
func (r *Run) Close(endedAt time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	r.meta.EndedAt = &endedAt
	err := r.writeMetaLocked()
	if cerr := r.deliveries.Close(); err == nil {
		err = cerr
	}
	return err
}

func (r *Run) writeMeta() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.writeMetaLocked()
}

func (r *Run) writeMetaLocked() error {
	return writeJSON(filepath.Join(r.Dir, "meta.json"), r.meta)
}

// ReadMeta reads meta.json from a run directory.
func ReadMeta(dir string) (Meta, error) {
	var m Meta
	data, err := os.ReadFile(filepath.Join(dir, "meta.json"))
	if err != nil {
		return m, err
	}
	if err := json.Unmarshal(data, &m); err != nil {
		return m, fmt.Errorf("meta.json: %w", err)
	}
	return m, nil
}

// CountEvents returns how many events a run recorded.
func CountEvents(dir string) (int, error) {
	matches, err := filepath.Glob(filepath.Join(dir, "events", "*.json"))
	return len(matches), err
}

// FindRun resolves a run ID under root: an exact ID, a unique prefix of one,
// or "last" for the most recently started run.
func FindRun(root, id string) (string, error) {
	entries, err := os.ReadDir(root)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("no runs found in %s", root)
		}
		return "", err
	}
	var runs []string
	for _, e := range entries {
		if e.IsDir() {
			if _, err := os.Stat(filepath.Join(root, e.Name(), "meta.json")); err == nil {
				runs = append(runs, e.Name())
			}
		}
	}
	if len(runs) == 0 {
		return "", fmt.Errorf("no runs found in %s", root)
	}

	if id == "last" {
		var best string
		var bestAt time.Time
		for _, r := range runs {
			m, err := ReadMeta(filepath.Join(root, r))
			if err == nil && (best == "" || m.StartedAt.After(bestAt)) {
				best, bestAt = r, m.StartedAt
			}
		}
		if best == "" {
			return "", fmt.Errorf("no readable runs in %s", root)
		}
		return filepath.Join(root, best), nil
	}

	var matches []string
	for _, r := range runs {
		if r == id {
			return filepath.Join(root, r), nil
		}
		if strings.HasPrefix(r, id) {
			matches = append(matches, r)
		}
	}
	switch len(matches) {
	case 0:
		return "", fmt.Errorf("run %q not found in %s", id, root)
	case 1:
		return filepath.Join(root, matches[0]), nil
	default:
		return "", fmt.Errorf("run %q is ambiguous: %s", id, strings.Join(matches, ", "))
	}
}

// ReadEvents loads every recorded event of a run, in arrival order,
// with its original headers and body bytes.
func ReadEvents(dir string) ([]*event.Event, error) {
	metas, err := filepath.Glob(filepath.Join(dir, "events", "*.json"))
	if err != nil {
		return nil, err
	}
	var out []*event.Event
	for _, path := range metas {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		var m EventMeta
		if err := json.Unmarshal(data, &m); err != nil {
			return nil, fmt.Errorf("%s: %w", filepath.Base(path), err)
		}
		body, err := os.ReadFile(filepath.Join(dir, "events", m.BodyFile))
		if err != nil {
			return nil, fmt.Errorf("event %d body: %w", m.Seq, err)
		}
		out = append(out, &event.Event{
			Seq: m.Seq, ReceivedAt: m.ReceivedAt, Method: m.Method, Path: m.Path,
			Header: m.Header, Body: body, ID: m.ID, Type: m.Type,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Seq < out[j].Seq })
	return out, nil
}

// ReadDeliveries reads deliveries.jsonl from a run directory.
func ReadDeliveries(dir string) ([]Delivery, error) {
	data, err := os.ReadFile(filepath.Join(dir, "deliveries.jsonl"))
	if err != nil {
		return nil, err
	}
	var out []Delivery
	for i, line := range bytes.Split(data, []byte("\n")) {
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		var d Delivery
		if err := json.Unmarshal(line, &d); err != nil {
			return nil, fmt.Errorf("deliveries.jsonl line %d: %w", i+1, err)
		}
		out = append(out, d)
	}
	return out, nil
}

// writeJSON writes v atomically (temp file + rename).
func writeJSON(path string, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, append(data, '\n'), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
