package cli

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"time"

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
	process := deploy.Process
	if cause := deploy.Operation.FailureCause; cause != "" && (process == nil || process.TerminalCause != cause) {
		if _, err := fmt.Fprintf(out, "Failure cause: %q\n", cause); err != nil {
			return err
		}
	}
	if err := printNodeStatus(out, "", deploy.Node); err != nil {
		return err
	}
	// A failed deploy keeps its last start problem. The process can still have started
	// after a deadline, but one that ended the deploy itself did not.
	problem := deploy.Operation.StartProblem
	neverStarted := problem != "" && process != nil && process.TerminalCause != "" && process.TerminalCause == deploy.Operation.FailureCause
	if err := printProcessStatus(out, "", deploy.Restarts, process, neverStarted); err != nil {
		return err
	}
	if err := printStartProblem(out, "Start problem", deploy.StartProblem); err != nil {
		return err
	}
	if process == nil || neverStarted {
		if err := printStartProblem(out, "Last start problem", problem); err != nil {
			return err
		}
	}
	for _, earlier := range status.EarlierVersions {
		if _, err := fmt.Fprintf(out, "Earlier version still in place: %s (version %d), slot %q\n",
			earlier.RevisionID, earlier.RevisionVersion, earlier.Slot); err != nil {
			return err
		}
		if err := printNodeStatus(out, "  ", earlier.Node); err != nil {
			return err
		}
		if err := printProcessStatus(out, "  ", earlier.Restarts, earlier.Process, false); err != nil {
			return err
		}
		if err := printStartProblem(out, "  Start problem", earlier.StartProblem); err != nil {
			return err
		}
	}
	return nil
}

func printNodeStatus(out io.Writer, indent string, node *api.NodeStatus) error {
	if node == nil {
		return nil
	}
	contact := "no contact since the server started"
	if node.LastContactSeconds != nil {
		contact = fmt.Sprintf("last contact %s ago", time.Duration(*node.LastContactSeconds)*time.Second)
	}
	_, err := fmt.Fprintf(out, "%sNode: %s, %s\n", indent, node.NodeID, contact)
	return err
}

func printProcessStatus(out io.Writer, indent string, restarts int64, process *api.DeployProcessStatus, neverStarted bool) error {
	if restarts > 0 {
		if _, err := fmt.Fprintf(out, "%sRestarts: %d\n", indent, restarts); err != nil {
			return err
		}
	}
	if process == nil {
		_, err := fmt.Fprintf(out, "%sProcess: unobserved\n", indent)
		return err
	}
	ready := "no"
	if process.EverReady {
		ready = "yes"
	}
	start := "recorded"
	if neverStarted {
		start = "failed"
	}
	if _, err := fmt.Fprintf(out, "%sProcess start: %s\n%sFirst readiness recorded: %s\n", indent, start, indent, ready); err != nil {
		return err
	}
	if process.TerminalCause != "" {
		_, err := fmt.Fprintf(out, "%sProcess outcome: %q\n", indent, process.TerminalCause)
		return err
	}
	return nil
}
