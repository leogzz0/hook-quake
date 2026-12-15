package cli

import (
	"encoding/json"
	"fmt"

	"github.com/spf13/cobra"

	"github.com/leogzz0/hook-quake/internal/record"
	"github.com/leogzz0/hook-quake/internal/report"
)

func newReportCmd() *cobra.Command {
	var recordDir string
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "report <run-id>",
		Short: "Print the report of a past run",
		Long: `Print the report of a past run. <run-id> can be the full ID, a unique
prefix of it, or "last" for the most recent run. The report is also saved
as report.json in the run's directory.`,
		Example: `  hook-quake report 7c1e
  hook-quake report last --json`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			dir, err := record.FindRun(recordDir, args[0])
			if err != nil {
				return err
			}
			r, err := report.Load(dir)
			if err != nil {
				return err
			}
			if err := report.Write(dir, r); err != nil {
				return fmt.Errorf("write report.json: %w", err)
			}
			out := cmd.OutOrStdout()
			if asJSON {
				enc := json.NewEncoder(out)
				enc.SetIndent("", "  ")
				return enc.Encode(r)
			}
			fmt.Fprint(out, report.Text(r.Summary))
			return nil
		},
	}
	cmd.Flags().StringVar(&recordDir, "record", ".hook-quake/runs", "where runs are stored")
	cmd.Flags().BoolVar(&asJSON, "json", false, "print the full report.json instead of the summary")
	return cmd
}
