package cli

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"

	"github.com/spf13/cobra"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/apiclient"
)

func newStatusCmd() *cobra.Command {
	var endpoint, caFile string
	cmd := &cobra.Command{
		Use:   "status <space-id>/<project-id>",
		Short: "Read a project's recorded deployment status",
		Args:  usageArgs(cobra.ExactArgs(1)),
		RunE: func(cmd *cobra.Command, args []string) error {
			if endpoint == "" {
				return &usageError{errors.New("status requires --endpoint")}
			}
			target, err := projectTarget(args[0])
			if err != nil {
				return &usageError{err}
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
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt)
			defer stop()
			if _, err := client.Info(ctx); err != nil {
				return err
			}
			status, err := client.ProjectStatus(ctx, target, token)
			if err != nil {
				return err
			}
			return printProjectStatus(cmd.OutOrStdout(), target, status)
		},
	}
	cmd.Flags().StringVar(&endpoint, "endpoint", "", "installation HTTPS endpoint")
	cmd.Flags().StringVar(&caFile, "ca-cert", "", "PEM CA certificates to trust in addition to system roots")
	return cmd
}

func printProjectStatus(out io.Writer, target apiclient.DeployTarget, status api.ProjectStatus) error {
	if _, err := fmt.Fprintf(out, "Project: %s/%s\n", target.SpaceID, target.ProjectID); err != nil {
		return err
	}
	deploy := status.Deployment
	if deploy == nil {
		_, err := fmt.Fprintln(out, "No deployment recorded")
		return err
	}
	if _, err := fmt.Fprintf(out, "Deployment: %q\nRevision: %s (version %d)\nOperation: %s\n",
		deploy.Operation.Status, deploy.RevisionID, deploy.RevisionVersion, deploy.Operation.OperationID); err != nil {
		return err
	}
	process := deploy.Process
	if process == nil {
		_, err := fmt.Fprintln(out, "Process: unobserved")
		return err
	}
	ready := "no"
	if process.EverReady {
		ready = "yes"
	}
	if _, err := fmt.Fprintf(out, "Process start: recorded\nFirst readiness recorded: %s\n", ready); err != nil {
		return err
	}
	if process.TerminalCause != "" {
		_, err := fmt.Fprintf(out, "Process outcome: %q\n", process.TerminalCause)
		return err
	}
	return nil
}
