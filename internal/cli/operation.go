package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"

	"github.com/spf13/cobra"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/apiclient"
)

func newOperationCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "operation", Short: "Read recorded operation progress"}
	cmd.AddCommand(
		newOperationActionCmd("inspect", "Read the current state of an operation", inspectOperation),
		newOperationActionCmd("watch", "Follow an operation to its terminal state", watchOperation),
	)
	return cmd
}

func newOperationActionCmd(action, description string, run func(*cobra.Command, *apiclient.Client, string, string) error) *cobra.Command {
	var endpoint, caFile string
	cmd := &cobra.Command{
		Use:   action + " <operation-id>",
		Short: description,
		Args:  usageArgs(cobra.ExactArgs(1)),
		RunE: func(cmd *cobra.Command, args []string) error {
			if endpoint == "" {
				return &usageError{fmt.Errorf("operation %s requires --endpoint", action)}
			}
			id := args[0]
			if !api.ValidOperationID(id) {
				return &usageError{errors.New("an explicit operation ID is required")}
			}
			token, err := installationToken()
			if err != nil {
				return err
			}
			httpClient, err := apiclient.HTTPClientWithCA(caFile)
			if err != nil {
				return &usageError{err}
			}
			if httpClient != nil {
				defer httpClient.CloseIdleConnections()
			}
			client, err := apiclient.New(endpoint, httpClient)
			if err != nil {
				return &usageError{err}
			}
			return run(cmd, client, id, token)
		},
	}
	cmd.Flags().StringVar(&endpoint, "endpoint", "", "installation HTTPS endpoint")
	cmd.Flags().StringVar(&caFile, "ca-cert", "", "PEM CA certificates to trust in addition to system roots")
	return cmd
}

func inspectOperation(cmd *cobra.Command, client *apiclient.Client, id, token string) error {
	ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt)
	if _, err := client.Info(ctx); err != nil {
		stop()
		return err
	}
	snapshot, err := client.Operation(ctx, id, token)
	stop()
	if err != nil {
		return err
	}
	out := cmd.OutOrStdout()
	if _, err := fmt.Fprintf(out, "Operation: %s\nKind: %q\nStatus: %q\nVersion: %d\n",
		snapshot.OperationID, snapshot.Kind, snapshot.Status, snapshot.Version); err != nil {
		return err
	}
	if snapshot.FailureCause != "" {
		if _, err := fmt.Fprintf(out, "Failure cause: %q\n", snapshot.FailureCause); err != nil {
			return err
		}
	}
	label := "Start problem"
	if snapshot.Terminal() {
		label = "Last start problem"
	}
	return printStartProblem(out, label, snapshot.StartProblem)
}

func watchOperation(cmd *cobra.Command, client *apiclient.Client, id, token string) error {
	ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt)
	defer stop()
	// Restore default handling after the first interrupt so another Ctrl+C
	// can terminate a watch whose output destination is blocked.
	restore := context.AfterFunc(ctx, stop)
	defer restore()
	if _, err := client.Info(ctx); err != nil {
		return err
	}
	return followOperation(ctx, cmd.OutOrStdout(), client, id, token)
}

func followOperation(ctx context.Context, out io.Writer, client *apiclient.Client, id, token string) error {
	terminal, err := client.WatchOperation(ctx, id, token, func(snapshot api.OperationSnapshot) error {
		_, err := fmt.Fprintf(out, "Operation %s (%q) at version %d: %q\n",
			snapshot.OperationID, snapshot.Kind, snapshot.Version, snapshot.Status)
		return err
	}, func(problem string) error {
		if problem == "" {
			_, err := fmt.Fprintf(out, "Operation %s: the start problem is no longer reported\n", id)
			return err
		}
		_, err := fmt.Fprintf(out, "Operation %s waits, start problem: %s\n", id, describeStartProblem(problem))
		return err
	})
	if err != nil {
		return fmt.Errorf("watch operation %s: %w", id, err)
	}
	if terminal.Status != "succeeded" {
		if terminal.FailureCause != "" && terminal.StartProblem != "" {
			return fmt.Errorf("operation %s ended with status %q: %q; last start problem: %s", id, terminal.Status, terminal.FailureCause, describeStartProblem(terminal.StartProblem))
		}
		if terminal.FailureCause != "" {
			return fmt.Errorf("operation %s ended with status %q: %q", id, terminal.Status, terminal.FailureCause)
		}
		return fmt.Errorf("operation %s ended with status %q", id, terminal.Status)
	}
	return nil
}
