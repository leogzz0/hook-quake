// Package cli defines the hook-quake commands.
package cli

import (
	"fmt"

	"github.com/spf13/cobra"
)

// Version is set at build time with -ldflags "-X github.com/leogzz0/hook-quake/internal/cli.Version=…".
var Version = "dev"

// NewRoot returns the root command with all subcommands attached.
func NewRoot() *cobra.Command {
	root := &cobra.Command{
		Use:   "hook-quake",
		Short: "Break your webhook integration before production does",
		Long: `hook-quake is a local proxy that sits between a webhook provider and your app.
It re-delivers events the way real providers behave on a bad day:
duplicated, out of order, late, and retried.`,
		Version:       Version,
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.AddCommand(
		newListenCmd(),
		planned("run <scenario.yaml>", "Start the proxy, configured from a scenario file"),
		planned("send <event.json>", "Inject an event by hand, for offline demos or providers without a sandbox"),
		planned("replay <run-id>", "Re-deliver a recorded run with the same seed and timing"),
		planned("report <run-id>", "Print the report of a past run"),
	)
	return root
}

// planned is a placeholder for a command that is not built yet.
func planned(use, short string) *cobra.Command {
	return &cobra.Command{
		Use:   use,
		Short: short + " (not available yet)",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return fmt.Errorf("%q is not available yet: it is planned for v0.1.0", cmd.Name())
		},
	}
}
