package proxy

import (
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"

	"github.com/leogzz0/hook-quake/internal/record"
)

// Printer writes one line per delivery, safe for concurrent use.
type Printer struct {
	mu  sync.Mutex
	Out io.Writer
	Err io.Writer
}

// Delivery prints a line such as:
//
//	→ evt_8f2a  payment_intent.succeeded  copy 2/3  · 500 · 120ms
func (p *Printer) Delivery(d record.Delivery) {
	var tags []string
	if d.Copies > 1 {
		tags = append(tags, fmt.Sprintf("copy %d/%d", d.Copy, d.Copies))
	}
	if d.Attempt > 1 {
		tags = append(tags, fmt.Sprintf("retry %d", d.Attempt-1))
	}
	for _, f := range d.Faults {
		if f != "duplicate" { // already shown as "copy n/m"
			tags = append(tags, f)
		}
	}
	status := strconv.Itoa(d.Status)
	if d.Status == 0 {
		status = d.Outcome
	}
	line := fmt.Sprintf("→ %s  %s", d.EventID, d.Type)
	if len(tags) > 0 {
		line += "  " + strings.Join(tags, ", ")
	}
	line += fmt.Sprintf("  · %s · %dms", status, d.LatencyMS)
	if d.Error != "" && d.Outcome == "error" {
		line += "  (" + d.Error + ")"
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	fmt.Fprintln(p.Out, line)
}

// Infof prints an informational line.
func (p *Printer) Infof(format string, args ...any) {
	p.mu.Lock()
	defer p.mu.Unlock()
	fmt.Fprintf(p.Out, format+"\n", args...)
}

// Errorf prints an error line.
func (p *Printer) Errorf(format string, args ...any) {
	p.mu.Lock()
	defer p.mu.Unlock()
	fmt.Fprintf(p.Err, "hook-quake: "+format+"\n", args...)
}
