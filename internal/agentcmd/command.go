// Package agentcmd implements the chmura-agent command line.
package agentcmd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/spf13/cobra"

	"github.com/daropotter/chmura/internal/apiclient"
	"github.com/daropotter/chmura/internal/version"
)

type usageError struct{ error }

var errIdentityConflict = errors.New("identity directory belongs to another enrollment")

// Execute runs the agent command and returns its process exit code.
func Execute(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if handled, code := version.Run(args, stdout); handled {
		return code
	}
	root := &cobra.Command{
		Use: "chmura-agent", Short: "Connect a node to a Chmura installation",
		SilenceErrors: true, SilenceUsage: true,
	}
	root.CompletionOptions.DisableDefaultCmd = true
	root.SetFlagErrorFunc(func(_ *cobra.Command, err error) error { return &usageError{err} })
	root.AddCommand(newJoinCmd(), newConnectCmd())
	root.SetArgs(args)
	root.SetOut(stdout)
	root.SetErr(stderr)
	err := root.ExecuteContext(ctx)
	if err == nil {
		return 0
	}
	fmt.Fprintln(stderr, "Error:", err)
	var usage *usageError
	var status *apiclient.HTTPStatusError
	switch {
	case errors.Is(err, context.Canceled):
		return 130
	case errors.As(err, &usage), strings.HasPrefix(err.Error(), "unknown command"):
		return 2
	case errors.Is(err, errIdentityConflict), errors.Is(err, errSessionReplaced), errors.As(err, &status) && status.StatusCode == http.StatusConflict:
		return 3
	default:
		return 1
	}
}
