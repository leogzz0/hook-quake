// Package cli defines the hook-quake commands.
package cli

import "github.com/spf13/cobra"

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
		newRunCmd(),
		newSendCmd(),
		newReplayCmd(),
		newReportCmd(),
	)
	return root
}
