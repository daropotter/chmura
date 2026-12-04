package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"

	"github.com/spf13/cobra"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/apiclient"
)

func newOperationCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "operation", Short: "Inspect recorded operations"}
	cmd.AddCommand(newOperationInspectCmd())
	return cmd
}

func newOperationInspectCmd() *cobra.Command {
	var endpoint, caFile string
	cmd := &cobra.Command{
		Use:   "inspect <operation-id>",
		Short: "Read the current state of an operation",
		Args:  usageArgs(cobra.ExactArgs(1)),
		RunE: func(cmd *cobra.Command, args []string) error {
			if endpoint == "" {
				return &usageError{errors.New("operation inspect requires --endpoint")}
			}
			id := args[0]
			if !api.ValidOperationID(id) {
				return &usageError{errors.New("an explicit operation ID is required")}
			}
			token, err := installationToken()
			if err != nil {
				return err
			}
			httpClient, err := installationHTTPClient(caFile)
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
			snapshot, err := inspectOperation(cmd.Context(), client, id, token)
			if err != nil {
				return err
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "Operation: %s\nKind: %q\nStatus: %q\nVersion: %d\n",
				snapshot.OperationID, snapshot.Kind, snapshot.Status, snapshot.Version)
			return err
		},
	}
	cmd.Flags().StringVar(&endpoint, "endpoint", "", "installation HTTPS endpoint")
	cmd.Flags().StringVar(&caFile, "ca-cert", "", "PEM CA certificates to trust in addition to system roots")
	return cmd
}

func inspectOperation(ctx context.Context, client *apiclient.Client, id, token string) (api.OperationSnapshot, error) {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt)
	defer stop()
	if _, err := client.Info(ctx); err != nil {
		return api.OperationSnapshot{}, err
	}
	return client.Operation(ctx, id, token)
}
