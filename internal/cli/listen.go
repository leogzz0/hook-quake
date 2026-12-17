package cli

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/leogzz0/hook-quake/internal/config"
	"github.com/leogzz0/hook-quake/internal/console"
	"github.com/leogzz0/hook-quake/internal/deliver"
	"github.com/leogzz0/hook-quake/internal/event"
	"github.com/leogzz0/hook-quake/internal/fault"
	"github.com/leogzz0/hook-quake/internal/pipeline"
	"github.com/leogzz0/hook-quake/internal/proxy"
	"github.com/leogzz0/hook-quake/internal/record"
	"github.com/leogzz0/hook-quake/internal/report"
	"github.com/leogzz0/hook-quake/internal/schedule"
)

type listenFlags struct {
	port          int
	forward       string
	timeout       time.Duration
	dup           string
	dupCount      string
	dupSpacing    string
	reorderWindow string
	delay         string
	retry         string
	retryBackoff  string
	stale         string
	seed          string
	recordDir     string
}

// ListenOptions is the validated form of the listen flags.
type ListenOptions struct {
	Port          int
	Forward       string
	Timeout       time.Duration
	Dup           float64
	DupCount      config.IntRange
	DupSpacing    config.DurationRange
	ReorderWindow time.Duration
	Delay         config.DurationRange
	Retry         bool
	Backoff       []time.Duration
	Stale         bool
	Seed          int64
	RecordDir     string

	// Set by run (scenario files); zero values mean plain listen.
	Command   string                            // "listen" or "run"
	Name      string                            // scenario name
	Scenario  string                            // scenario file path
	RetryOn   map[deliver.Outcome]bool          // nil: every non-2xx outcome
	FaultsFor func(e *event.Event) fault.Config // per-event faults from rules
	Rules     int                               // number of rules, for display
}

func newListenCmd() *cobra.Command {
	var f listenFlags
	cmd := &cobra.Command{
		Use:   "listen",
		Short: "Start the proxy, configured with flags",
		Example: `  hook-quake listen --forward http://localhost:8000/webhooks
  hook-quake listen --port 4400 --forward http://localhost:8000/webhooks \
    --dup 0.3 --reorder-window 5s --delay 0-3s --seed 42`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			opts, err := f.validate()
			if err != nil {
				return err
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return Listen(ctx, opts, cmd.OutOrStdout(), cmd.ErrOrStderr())
		},
	}
	fl := cmd.Flags()
	fl.IntVar(&f.port, "port", 4400, "port hook-quake listens on")
	fl.StringVar(&f.forward, "forward", "", "your app's webhook URL (required)")
	fl.DurationVar(&f.timeout, "timeout", 10*time.Second, "how long to wait for your app to answer")
	fl.StringVar(&f.dup, "dup", "0", "probability (0 to 1) that an event is duplicated")
	fl.StringVar(&f.dupCount, "dup-count", "1-2", "extra copies per duplicated event")
	fl.StringVar(&f.dupSpacing, "dup-spacing", "0-2s", "gap before each extra copy of a duplicated event")
	fl.StringVar(&f.reorderWindow, "reorder-window", "0s", "events inside this window can be shuffled")
	fl.StringVar(&f.delay, "delay", "0s", "fixed (2s) or random (0-5s) delay before each delivery")
	fl.StringVar(&f.retry, "retry", "on", "retry like a provider on non-2xx or timeout (on|off)")
	fl.StringVar(&f.retryBackoff, "retry-backoff", "5s,30s,2m", "wait before each retry; the list length is the retry limit")
	fl.StringVar(&f.stale, "stale", "off", "allow delays past the signature tolerance window (on|off)")
	fl.StringVar(&f.seed, "seed", "", "makes a run reproducible (default random, printed at start)")
	fl.StringVar(&f.recordDir, "record", ".hook-quake/runs", "where runs are stored")
	_ = cmd.MarkFlagRequired("forward")
	return cmd
}

func (f listenFlags) validate() (ListenOptions, error) {
	var o ListenOptions
	var err error

	if f.port < 1 || f.port > 65535 {
		return o, fmt.Errorf("--port %d: want 1 to 65535", f.port)
	}
	o.Port = f.port

	if o.Forward, err = validateForward(f.forward); err != nil {
		return o, err
	}
	if f.timeout <= 0 {
		return o, fmt.Errorf("--timeout must be positive")
	}
	o.Timeout = f.timeout

	if o.Dup, err = config.ParseProbability(f.dup); err != nil {
		return o, fmt.Errorf("--dup: %w", err)
	}
	if o.DupCount, err = config.ParseIntRange(f.dupCount); err != nil {
		return o, fmt.Errorf("--dup-count: %w", err)
	}
	if o.DupCount.Max < 1 {
		return o, fmt.Errorf("--dup-count: want at least 1 extra copy")
	}
	if o.DupSpacing, err = config.ParseDurationRange(f.dupSpacing); err != nil {
		return o, fmt.Errorf("--dup-spacing: %w", err)
	}
	if o.Backoff, err = config.ParseDurationList(f.retryBackoff); err != nil {
		return o, fmt.Errorf("--retry-backoff: %w", err)
	}
	win, err := config.ParseDurationRange(f.reorderWindow)
	if err != nil || win.Min != win.Max {
		return o, fmt.Errorf("--reorder-window: want a single duration like 5s")
	}
	o.ReorderWindow = win.Max
	if o.Delay, err = config.ParseDurationRange(f.delay); err != nil {
		return o, fmt.Errorf("--delay: %w", err)
	}
	if o.Retry, err = parseOnOff(f.retry); err != nil {
		return o, fmt.Errorf("--retry: %w", err)
	}
	if o.Stale, err = parseOnOff(f.stale); err != nil {
		return o, fmt.Errorf("--stale: %w", err)
	}

	if f.seed == "" {
		o.Seed, err = randomSeed()
		if err != nil {
			return o, err
		}
	} else if o.Seed, err = strconv.ParseInt(f.seed, 10, 64); err != nil {
		return o, fmt.Errorf("--seed %q: want an integer", f.seed)
	}
	o.RecordDir = f.recordDir
	return o, nil
}

func validateForward(s string) (string, error) {
	if s == "" {
		return "", errors.New("--forward is required: your app's webhook URL, e.g. http://localhost:8000/webhooks")
	}
	u, err := url.Parse(s)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", fmt.Errorf("--forward %q: want an http:// or https:// URL", s)
	}
	return s, nil
}

func parseOnOff(s string) (bool, error) {
	switch s {
	case "on", "true", "yes", "1":
		return true, nil
	case "off", "false", "no", "0":
		return false, nil
	}
	return false, fmt.Errorf("%q: want on or off", s)
}

// randomSeed returns a positive seed that is short enough to retype.
func randomSeed() (int64, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return 0, fmt.Errorf("generate seed: %w", err)
	}
	return int64(binary.BigEndian.Uint64(b[:]) % 1_000_000), nil
}

// faultSummary describes the active faults in one line.
func (o ListenOptions) faultSummary() string {
	var parts []string
	if o.Dup > 0 {
		parts = append(parts, fmt.Sprintf("duplicate %g (+%s copies, %s apart)", o.Dup, o.DupCount, o.DupSpacing))
	}
	if o.ReorderWindow > 0 {
		parts = append(parts, "reorder "+o.ReorderWindow.String())
	}
	if !o.Delay.IsZero() {
		parts = append(parts, "delay "+o.Delay.String())
	}
	if o.Retry && len(o.Backoff) > 0 {
		retry := "retry " + joinDurations(o.Backoff)
		if o.RetryOn != nil {
			retry += " on " + strings.Join(outcomeNames(o.RetryOn), ",")
		}
		parts = append(parts, retry)
	}
	if o.Rules > 0 {
		parts = append(parts, count(o.Rules, "rule", "rules"))
	}
	if len(parts) == 0 {
		return "none (pass-through)"
	}
	return strings.Join(parts, " · ")
}

// outcomeNames lists outcomes in a fixed order.
func outcomeNames(on map[deliver.Outcome]bool) []string {
	var out []string
	for _, o := range []deliver.Outcome{deliver.Outcome3xx, deliver.Outcome4xx, deliver.Outcome5xx, deliver.OutcomeTimeout, deliver.OutcomeError} {
		if on[o] {
			out = append(out, string(o))
		}
	}
	return out
}

func joinDurations(ds []time.Duration) string {
	s := make([]string, len(ds))
	for i, d := range ds {
		s[i] = d.String()
	}
	return strings.Join(s, ",")
}

// Listen runs the proxy until ctx is cancelled.
func Listen(ctx context.Context, o ListenOptions, stdout, stderr io.Writer) error {
	log := &console.Printer{Out: stdout, Err: stderr}
	if o.Command == "" {
		o.Command = "listen"
	}
	retryOn := o.RetryOn
	if retryOn == nil {
		retryOn = pipeline.RetryOnNon2xx
	}

	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", o.Port))
	if err != nil {
		return fmt.Errorf("listen on port %d: %w", o.Port, err)
	}

	run, err := record.Create(o.RecordDir, record.Meta{
		Command:   o.Command,
		Name:      o.Name,
		Seed:      o.Seed,
		Forward:   o.Forward,
		StartedAt: time.Now(),
		Settings: map[string]any{
			"port": o.Port, "timeout": o.Timeout.String(),
			"dup": o.Dup, "dup_count": o.DupCount.String(), "dup_spacing": o.DupSpacing.String(),
			"reorder_window": o.ReorderWindow.String(), "delay": o.Delay.String(),
			"retry": o.Retry, "retry_backoff": joinDurations(o.Backoff), "retry_on": outcomeNames(retryOn),
			"stale": o.Stale, "scenario": o.Scenario, "rules": o.Rules,
		},
	})
	if err != nil {
		ln.Close()
		return err
	}

	pl := pipeline.New(pipeline.Config{
		Seed: o.Seed,
		Faults: fault.Config{
			Dup: o.Dup, DupCount: o.DupCount, DupSpacing: o.DupSpacing, Delay: o.Delay,
		},
		ReorderWindow: o.ReorderWindow,
		FaultsFor:     o.FaultsFor,
		Retry:         o.Retry,
		RetryOn:       retryOn,
		Backoff:       o.Backoff,
	}, schedule.RealClock{}, deliver.New(o.Forward, o.Timeout), run, log)
	p := proxy.New(run, pl, log)
	srv := &http.Server{Handler: p, ReadHeaderTimeout: 10 * time.Second}

	title := "hook-quake " + o.Command
	if o.Name != "" {
		title += " " + o.Name
	}
	log.Infof("%s  run=%s  seed=%d", title, run.ID(), o.Seed)
	log.Infof("  receiving on  http://localhost:%d", o.Port)
	log.Infof("  forwarding to %s", o.Forward)
	log.Infof("  faults        %s", o.faultSummary())
	if o.Stale {
		log.Infof("  note: --stale is not applied yet in this build")
	}
	log.Infof("")

	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()

	select {
	case <-ctx.Done():
	case err := <-errc:
		if !errors.Is(err, http.ErrServerClosed) {
			pl.Stop(0)
			run.Close(time.Now())
			return fmt.Errorf("server: %w", err)
		}
	}

	log.Infof("\nstopping…")
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
	if n := pl.Stop(o.Timeout + time.Second); n > 0 {
		log.Infof("cancelled %d scheduled deliveries (recorded as \"cancelled\")", n)
	}
	if err := run.Close(time.Now()); err != nil {
		return fmt.Errorf("close run: %w", err)
	}
	_, err = finishRun(run.Dir, log)
	return err
}

// finishRun writes report.json and prints the run's summary.
func finishRun(dir string, log *console.Printer) (report.Report, error) {
	r, err := report.Load(dir)
	if err != nil {
		return r, fmt.Errorf("build report: %w", err)
	}
	if err := report.Write(dir, r); err != nil {
		return r, fmt.Errorf("write report.json: %w", err)
	}
	log.Infof("\n%s", report.Text(r.Summary))
	log.Infof("Saved      %s", dir)
	return r, nil
}
