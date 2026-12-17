package cli

import (
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/leogzz0/hook-quake/internal/scenario"
)

type runFlags struct {
	seed      string
	port      int
	forward   string
	recordDir string
	check     bool
}

func newRunCmd() *cobra.Command {
	var f runFlags
	cmd := &cobra.Command{
		Use:   "run <scenario.yaml>",
		Short: "Start the proxy, configured from a scenario file",
		Long: `Start the proxy with the faults, retries and rules of a scenario file.
Flags given on the command line override the file.

With --check, only validate the file and print what it would do.`,
		Example: `  hook-quake run payments-bad-day.yaml
  hook-quake run payments-bad-day.yaml --seed 7
  hook-quake run payments-bad-day.yaml --check`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			s, err := scenario.Load(args[0])
			if err != nil {
				return err
			}
			o, err := f.options(cmd, s)
			if err != nil {
				return err
			}
			if f.check {
				out := cmd.OutOrStdout()
				fmt.Fprintf(out, "%s: ok\n", args[0])
				fmt.Fprintf(out, "  name          %s\n", s.Name)
				fmt.Fprintf(out, "  seed          %s\n", seedText(s.Seed, cmd.Flags().Changed("seed"), o.Seed))
				fmt.Fprintf(out, "  receiving on  http://localhost:%d\n", o.Port)
				fmt.Fprintf(out, "  forwarding to %s\n", o.Forward)
				fmt.Fprintf(out, "  faults        %s\n", o.faultSummary())
				for i, r := range s.Rules {
					fmt.Fprintf(out, "  rule %d        %s == %q\n", i+1, r.PathText, r.Equals)
				}
				for _, line := range o.latenessNote() {
					fmt.Fprintf(out, "  %s\n", line)
				}
				return nil
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return Listen(ctx, o, cmd.OutOrStdout(), cmd.ErrOrStderr())
		},
	}
	fl := cmd.Flags()
	fl.StringVar(&f.seed, "seed", "", "override the scenario's seed")
	fl.IntVar(&f.port, "port", 0, "override listen.port")
	fl.StringVar(&f.forward, "forward", "", "override forward.url")
	fl.StringVar(&f.recordDir, "record", ".hook-quake/runs", "where runs are stored")
	fl.BoolVar(&f.check, "check", false, "validate the scenario and exit")
	return cmd
}

// options turns a scenario plus command-line overrides into ListenOptions.
func (f runFlags) options(cmd *cobra.Command, s *scenario.Scenario) (ListenOptions, error) {
	o := ListenOptions{
		Command:       "run",
		Name:          s.Name,
		Scenario:      s.Path,
		Port:          s.Port,
		Forward:       s.Forward,
		Timeout:       s.Timeout,
		Dup:           s.Faults.Dup,
		DupCount:      s.Faults.DupCount,
		DupSpacing:    s.Faults.DupSpacing,
		Delay:         s.Faults.Delay,
		Stale:         s.Faults.Stale,
		Tolerance:     s.Faults.Tolerance,
		ReorderWindow: s.ReorderWindow,
		Retry:         s.Retry,
		RetryOn:       s.RetryOn,
		Backoff:       s.Backoff,
		RecordDir:     f.recordDir,
		Rules:         len(s.Rules),
		RuleFaults:    s.RuleFaults(),
	}
	if len(s.Rules) > 0 {
		o.FaultsFor = s.FaultsFor
	}

	if cmd.Flags().Changed("port") {
		if f.port < 1 || f.port > 65535 {
			return o, fmt.Errorf("--port %d: want 1 to 65535", f.port)
		}
		o.Port = f.port
	}
	if cmd.Flags().Changed("forward") {
		fwd, err := validateForward(f.forward)
		if err != nil {
			return o, err
		}
		o.Forward = fwd
	}

	switch {
	case cmd.Flags().Changed("seed"):
		n, err := strconv.ParseInt(f.seed, 10, 64)
		if err != nil {
			return o, fmt.Errorf("--seed %q: want an integer", f.seed)
		}
		o.Seed = n
	case s.Seed != nil:
		o.Seed = *s.Seed
	default:
		n, err := randomSeed()
		if err != nil {
			return o, err
		}
		o.Seed = n
	}
	return o, nil
}

func seedText(fromFile *int64, overridden bool, seed int64) string {
	switch {
	case overridden:
		return fmt.Sprintf("%d (from --seed)", seed)
	case fromFile != nil:
		return strconv.FormatInt(seed, 10)
	default:
		return "random (set seed: in the file to make runs repeatable)"
	}
}
