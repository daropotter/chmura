package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/spf13/cobra"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/apiclient"
)

func newLogsCmd() *cobra.Command {
	var tail int64
	var revision string
	cmd := newProjectReadCmd("logs", "Read application logs for the current deployment or a version still in place", func(ctx context.Context, out io.Writer, client *apiclient.Client, target apiclient.DeployTarget, token string) error {
		logs, err := client.ProjectLogs(ctx, target, token, revision, tail)
		var status *apiclient.HTTPStatusError
		if errors.As(err, &status) && (status.StatusCode == http.StatusNotFound || status.StatusCode == http.StatusConflict) {
			return fmt.Errorf("%w: %s", err, missingLogsHint(status.StatusCode, revision))
		}
		if err != nil {
			return err
		}
		_, err = out.Write(logs)
		return err
	})
	cmd.PreRunE = func(cmd *cobra.Command, _ []string) error {
		if tail <= 0 {
			return &usageError{errors.New("--tail requires a positive line count")}
		}
		if cmd.Flags().Changed("revision") && !api.ValidOperationID(revision) {
			return &usageError{errors.New("--revision requires a revision ID from `chmura status`")}
		}
		return nil
	}
	cmd.Flags().Int64Var(&tail, "tail", api.DefaultLogTail, "number of lines to read from the end of the application log")
	cmd.Flags().StringVar(&revision, "revision", "", "read the version of this revision ID, as status shows it, instead of the current deployment")
	return cmd
}

// missingLogsHint says where the user can go on. The server answers 409 when the
// recorded process has no logs any more or was replaced during the read, and 404
// when there is no such process or it does not know the request.
func missingLogsHint(code int, revision string) string {
	switch {
	case revision == "" && code == http.StatusConflict:
		return "the logs of the current deployment are gone or its process just changed; if `chmura status` lists an earlier version still in place, --revision reads its logs"
	case revision == "":
		return "found no logs of the current deployment; if `chmura status` lists an earlier version still in place, --revision reads its logs"
	case code == http.StatusConflict:
		return fmt.Sprintf("the logs of revision %s are gone or its process just changed; check it with `chmura status`", revision)
	default:
		return fmt.Sprintf("found no logs of revision %s; if `chmura status` still lists it, it is restarting or this server does not support reading its logs", revision)
	}
}
