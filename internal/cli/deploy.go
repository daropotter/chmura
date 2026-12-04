package cli

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"

	"github.com/spf13/cobra"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/apiclient"
	"github.com/daropotter/chmura/internal/manifest"
)

func newDeployCmd() *cobra.Command {
	var endpoint, caFile, manifestFile string
	var detach bool
	cmd := &cobra.Command{
		Use:   "deploy <space-id>/<project-id>",
		Short: "Submit an application deployment",
		Args:  usageArgs(cobra.ExactArgs(1)),
		RunE: func(cmd *cobra.Command, args []string) error {
			if !detach {
				return &usageError{errors.New("deploy requires --detach until operation watching is available")}
			}
			if endpoint == "" {
				return &usageError{errors.New("deploy requires --endpoint")}
			}
			target, err := deployTarget(args[0])
			if err != nil {
				return &usageError{err}
			}
			token := os.Getenv("CHMURA_TOKEN")
			if token == "" || strings.ContainsAny(token, " \t\r\n") {
				return &usageError{errors.New("set CHMURA_TOKEN to the administrator bearer token")}
			}
			declaration, err := readDeployManifest(manifestFile)
			if err != nil {
				return &usageError{err}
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
			if _, err := fmt.Fprintf(cmd.ErrOrStderr(), "Deploy target %s/%s at %s\n", target.SpaceID, target.ProjectID, endpoint); err != nil {
				return err
			}
			receipt, err := submitDeploy(cmd.Context(), client, target, token, declaration)
			if errors.Is(err, apiclient.ErrDeployRequestTooLarge) {
				return &usageError{err}
			}
			if err != nil {
				return err
			}
			if _, err := fmt.Fprintln(cmd.OutOrStdout(), receipt.OperationID); err != nil {
				return fmt.Errorf("deploy accepted as %s, could not print operation ID: %w", receipt.OperationID, err)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&endpoint, "endpoint", "", "installation HTTPS endpoint")
	cmd.Flags().StringVar(&caFile, "ca-cert", "", "PEM CA certificates to trust in addition to system roots")
	cmd.Flags().StringVarP(&manifestFile, "file", "f", "chmura.yaml", "project manifest to submit")
	cmd.Flags().BoolVar(&detach, "detach", false, "return the operation ID on acceptance")
	return cmd
}

func submitDeploy(ctx context.Context, client *apiclient.Client, target apiclient.DeployTarget, token, declaration string) (api.DeployAccepted, error) {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt)
	defer stop()
	if _, err := client.Info(ctx); err != nil {
		return api.DeployAccepted{}, err
	}
	base, err := client.DeployBase(ctx, target, token)
	if err != nil {
		return api.DeployAccepted{}, err
	}
	return client.SubmitDeploy(ctx, target, token, rand.Text(), api.DeployRequest{
		BaseVersion: &base.Version, BaseRevisionID: base.RevisionID, Manifest: declaration,
	})
}

func deployTarget(address string) (apiclient.DeployTarget, error) {
	space, project, _ := strings.Cut(address, "/")
	for _, id := range []string{space, project} {
		if id == "" || id == "." || id == ".." || strings.ContainsAny(id, "/:\\ \t\r\n") {
			return apiclient.DeployTarget{}, errors.New("deploy requires an explicit space/project address using stable IDs")
		}
	}
	return apiclient.DeployTarget{SpaceID: space, ProjectID: project}, nil
}

func readDeployManifest(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("open manifest: %w", err)
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, api.MaxDeployRequestBytes+1))
	if err != nil {
		return "", fmt.Errorf("read manifest: %w", err)
	}
	if len(data) > api.MaxDeployRequestBytes {
		return "", errors.New("manifest exceeds the deploy request size limit")
	}
	if _, err := manifest.Parse(data); err != nil {
		return "", err
	}
	return string(data), nil
}
