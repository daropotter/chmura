package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/daropotter/chmura/internal/apiclient"
)

// Exit codes produced by the CLI, per docs/cli.md.
const (
	ExitOK          = 0   // success
	ExitError       = 1   // execution error
	ExitUsage       = 2   // bad arguments, configuration, or a missing confirmation
	ExitConflict    = 3   // state conflict
	ExitInterrupted = 130 // interrupted with Ctrl+C
)

// usageError marks an error as an argument/usage problem rather than an
// execution failure, so it maps to ExitUsage. Flag-parsing errors are wrapped
// in it via the root command's FlagErrorFunc.
type usageError struct{ err error }

func (e *usageError) Error() string { return e.err.Error() }
func (e *usageError) Unwrap() error { return e.err }

// Execute runs the chmura CLI and returns the process exit code. It renders its
// own error output, so the caller only forwards the code to os.Exit.
func Execute(args []string, stdout, stderr io.Writer) int {
	return ExecuteContext(context.Background(), args, stdout, stderr)
}

// ExecuteContext runs the CLI with the caller's cancellation context.
func ExecuteContext(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	root := NewRootCmd()
	root.SetArgs(args)
	root.SetOut(stdout)
	root.SetErr(stderr)
	// We classify and print errors ourselves; keep cobra from doing either.
	root.SilenceErrors = true
	root.SilenceUsage = true

	err := root.ExecuteContext(ctx)
	if err != nil {
		fmt.Fprintln(stderr, "Error:", err.Error())
	}
	return classify(err)
}

// classify maps argument errors, remote conflicts and interruptions to the CLI contract.
func classify(err error) int {
	if err == nil {
		return ExitOK
	}
	if errors.Is(err, context.Canceled) {
		return ExitInterrupted
	}
	var ue *usageError
	if errors.As(err, &ue) {
		return ExitUsage
	}
	var statusErr *apiclient.HTTPStatusError
	if errors.As(err, &statusErr) && statusErr.StatusCode == http.StatusConflict {
		return ExitConflict
	}
	// cobra reports an unknown subcommand and a NoArgs violation with the same
	// "unknown command ..." message; both are usage problems.
	if strings.HasPrefix(err.Error(), "unknown command") {
		return ExitUsage
	}
	return ExitError
}
