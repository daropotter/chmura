package cli

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"

	"github.com/spf13/cobra"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/apiclient"
)

func newStatusCmd() *cobra.Command {
	return newProjectReadCmd("status", "Read a project's recorded deployment status", func(ctx context.Context, out io.Writer, client *apiclient.Client, target apiclient.DeployTarget, token string) error {
		status, err := client.ProjectStatus(ctx, target, token)
		if err != nil {
			return err
		}
		return printProjectStatus(out, target, status)
	})
}

func newProjectReadCmd(name, short string, read func(context.Context, io.Writer, *apiclient.Client, apiclient.DeployTarget, string) error) *cobra.Command {
	var endpoint, caFile string
	cmd := &cobra.Command{
		Use:   name + " <space-id>/<project-id>",
		Short: short,
		Args:  usageArgs(cobra.ExactArgs(1)),
		RunE: func(cmd *cobra.Command, args []string) error {
			if endpoint == "" {
				return &usageError{fmt.Errorf("%s requires --endpoint", name)}
			}
			target, err := projectTarget(args[0])
			if err != nil {
				return &usageError{err}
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
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt)
			defer stop()
			if _, err := client.Info(ctx); err != nil {
				return err
			}
			return read(ctx, cmd.OutOrStdout(), client, target, token)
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
	if deploy.Restarts > 0 {
		if _, err := fmt.Fprintf(out, "Restarts: %d\n", deploy.Restarts); err != nil {
			return err
		}
	}
	process := deploy.Process
	if cause := deploy.Operation.FailureCause; cause != "" && (process == nil || process.TerminalCause != cause) {
		if _, err := fmt.Fprintf(out, "Failure cause: %q\n", cause); err != nil {
			return err
		}
	}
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
