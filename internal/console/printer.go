// Package console prints hook-quake's terminal output.
package console

import (
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"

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
//	→ evt_8f2a  payment_intent.succeeded  copy 2/3, delayed 1.2s  · 500 · 120ms
func (p *Printer) Delivery(d record.Delivery) {
	p.mu.Lock()
	defer p.mu.Unlock()
	fmt.Fprintln(p.Out, FormatDelivery(d))
}

// FormatDelivery returns the console line for a delivery.
func FormatDelivery(d record.Delivery) string {
	var tags []string
	if d.Copies > 1 {
		tags = append(tags, fmt.Sprintf("copy %d/%d", d.Copy, d.Copies))
	}
	if d.Attempt > 1 {
		tags = append(tags, fmt.Sprintf("retry %d", d.Attempt-1))
	}
	for _, f := range d.Faults {
		switch f {
		case "duplicate": // already shown as "copy n/m"
		case "delayed":
			tags = append(tags, "delayed "+FormatDuration(time.Duration(d.DelayMS)*time.Millisecond))
		case "stale":
			if d.DelayMS > 0 {
				tags = append(tags, "stale (held "+FormatDuration(time.Duration(d.DelayMS)*time.Millisecond)+")")
			} else {
				tags = append(tags, "stale")
			}
		default:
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
	return line
}

// FormatDuration prints 1.2s, 350ms or 2m5s.
func FormatDuration(d time.Duration) string {
	switch {
	case d < time.Second:
		return strconv.FormatInt(d.Milliseconds(), 10) + "ms"
	case d < time.Minute:
		return strconv.FormatFloat(d.Seconds(), 'f', 1, 64) + "s"
	default:
		return d.Round(time.Second).String()
	}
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
