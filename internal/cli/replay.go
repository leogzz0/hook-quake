package cli

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/leogzz0/hook-quake/internal/console"
	"github.com/leogzz0/hook-quake/internal/deliver"
	"github.com/leogzz0/hook-quake/internal/event"
	"github.com/leogzz0/hook-quake/internal/pipeline"
	"github.com/leogzz0/hook-quake/internal/record"
	"github.com/leogzz0/hook-quake/internal/replay"
	"github.com/leogzz0/hook-quake/internal/report"
	"github.com/leogzz0/hook-quake/internal/schedule"
)

// signatureTolerance is the shortest common provider tolerance (Stripe's).
const signatureTolerance = 5 * time.Minute

// ReplayOptions configures a replay.
type ReplayOptions struct {
	RunID     string
	RecordDir string
	Forward   string // empty: the original run's URL
	Speed     float64
}

func newReplayCmd() *cobra.Command {
	var o ReplayOptions
	cmd := &cobra.Command{
		Use:   "replay <run-id>",
		Short: "Re-deliver a recorded run with the same seed and timing",
		Long: `Re-deliver a recorded run: the same events, copies and bytes, sent at the
same offsets from the start. Retries are not copied from the original run;
they happen live, under its retry settings, depending on how your app answers.

The replay is recorded as a new run and compared with the original.
<run-id> can be the full ID, a unique prefix of it, or "last".`,
		Example: `  hook-quake replay 7c1e
  hook-quake replay last --speed 10
  hook-quake replay 7c1e --forward http://localhost:9000/webhooks`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			o.RunID = args[0]
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return Replay(ctx, o, cmd.OutOrStdout(), cmd.ErrOrStderr())
		},
	}
	fl := cmd.Flags()
	fl.StringVar(&o.RecordDir, "record", ".hook-quake/runs", "where runs are stored")
	fl.StringVar(&o.Forward, "forward", "", "send to this URL instead of the original run's")
	fl.Float64Var(&o.Speed, "speed", 1, "replay this many times faster (retry waits shrink too)")
	return cmd
}

// Replay re-delivers a recorded run until done or ctx is cancelled.
func Replay(ctx context.Context, o ReplayOptions, stdout, stderr io.Writer) error {
	log := &console.Printer{Out: stdout, Err: stderr}
	if o.Speed <= 0 {
		return fmt.Errorf("--speed must be positive")
	}

	origDir, err := record.FindRun(o.RecordDir, o.RunID)
	if err != nil {
		return err
	}
	meta, err := record.ReadMeta(origDir)
	if err != nil {
		return fmt.Errorf("read run: %w", err)
	}
	events, err := record.ReadEvents(origDir)
	if err != nil {
		return fmt.Errorf("read events: %w", err)
	}
	ds, err := record.ReadDeliveries(origDir)
	if err != nil {
		return fmt.Errorf("read deliveries: %w", err)
	}
	sched, err := replay.Build(events, ds, o.Speed)
	if err != nil {
		return err
	}
	if sched.Deliveries == 0 {
		return fmt.Errorf("run %s has no deliveries to replay", meta.RunID)
	}

	forward := meta.Forward
	if o.Forward != "" {
		forward = o.Forward
	}
	if forward, err = validateForward(forward); err != nil {
		return err
	}
	settings := replay.SettingsOf(meta)

	run, err := record.Create(o.RecordDir, record.Meta{
		Command:   "replay",
		Name:      meta.Name,
		ReplayOf:  meta.RunID,
		Seed:      meta.Seed,
		Forward:   forward,
		StartedAt: time.Now(),
		Settings: map[string]any{
			"speed": o.Speed, "timeout": settings.Timeout.String(),
			"retry": settings.Retry, "retry_backoff": joinDurations(settings.Backoff),
			"retry_on": outcomeNames(settings.RetryOn),
		},
	})
	if err != nil {
		return err
	}
	for _, it := range sched.Items {
		if err := run.SaveEvent(it.Event); err != nil {
			run.Close(time.Now())
			return fmt.Errorf("record event: %w", err)
		}
	}

	speed := ""
	if o.Speed != 1 {
		speed = fmt.Sprintf(" at %gx speed", o.Speed)
	}
	log.Infof("hook-quake replay %s  run=%s  seed=%d", meta.RunID, run.ID(), meta.Seed)
	log.Infof("  sending      %s of %s over %s%s",
		count(sched.Deliveries, "delivery", "deliveries"), count(len(sched.Items), "event", "events"),
		console.FormatDuration(sched.Span), speed)
	log.Infof("  forwarding   %s", forward)
	if sched.Skipped > 0 {
		log.Infof("  skipping     %s never delivered in the original run", count(sched.Skipped, "event", "events"))
	}
	if signed(events) && time.Since(meta.StartedAt) > signatureTolerance {
		log.Infof("  note: these events carry signatures from %s ago; providers that check",
			console.FormatDuration(time.Since(meta.StartedAt)))
		log.Infof("        timestamps (Stripe: 5 minutes) will reject them unless your app relaxes that check")
	}
	log.Infof("")

	pl := pipeline.New(pipeline.Config{
		Seed:    meta.Seed,
		Retry:   settings.Retry,
		RetryOn: settings.RetryOn,
		Backoff: replay.ScaleAll(settings.Backoff, o.Speed),
	}, schedule.RealClock{}, deliver.New(forward, settings.Timeout), run, log)
	for _, it := range sched.Items {
		pl.Replay(it.Event, it.Copies, it.Total)
	}

	done := make(chan struct{})
	go func() { pl.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		log.Infof("\nstopping…")
	}
	if n := pl.Stop(settings.Timeout + time.Second); n > 0 {
		log.Infof("cancelled %d scheduled deliveries (recorded as \"cancelled\")", n)
	}
	<-done
	if err := run.Close(time.Now()); err != nil {
		return fmt.Errorf("close run: %w", err)
	}

	after, err := finishRun(run.Dir, log)
	if err != nil {
		return err
	}
	before, err := report.Load(origDir)
	if err != nil {
		return fmt.Errorf("load original report: %w", err)
	}
	log.Infof("\n%s", report.Compare(before.Summary, after.Summary))
	return nil
}

// signed reports whether any event carries a signature header.
func signed(events []*event.Event) bool {
	for _, e := range events {
		for name := range e.Header {
			if strings.Contains(strings.ToLower(name), "signature") {
				return true
			}
		}
	}
	return false
}

func count(n int, one, many string) string {
	if n == 1 {
		return "1 " + one
	}
	return fmt.Sprintf("%d %s", n, many)
}
