package cli

import (
	"context"
	"errors"
	"io"

	"github.com/spf13/cobra"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/apiclient"
)

func newLogsCmd() *cobra.Command {
	var tail int64
	cmd := newProjectReadCmd("logs", "Read application logs for the current deployment", func(ctx context.Context, out io.Writer, client *apiclient.Client, target apiclient.DeployTarget, token string) error {
		logs, err := client.ProjectLogs(ctx, target, token, tail)
		if err != nil {
			return err
		}
		_, err = out.Write(logs)
		return err
	})
	cmd.PreRunE = func(*cobra.Command, []string) error {
		if tail <= 0 {
			return &usageError{errors.New("--tail requires a positive line count")}
		}
		return nil
	}
	cmd.Flags().Int64Var(&tail, "tail", api.DefaultLogTail, "number of lines to read from the end of the application log")
	return cmd
}
