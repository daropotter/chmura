package cli

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/signal"
	"slices"

	"github.com/spf13/cobra"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/apiclient"
	"github.com/daropotter/chmura/internal/manifest"
)

func newClusterApplyCmd() *cobra.Command {
	var endpoint, caFile, manifestFile string
	var dryRun bool
	cmd := &cobra.Command{
		Use:   "apply <cluster-id>",
		Short: "Apply a declaration to an existing cluster",
		Args:  usageArgs(cobra.ExactArgs(1)),
		RunE: func(cmd *cobra.Command, args []string) error {
			if endpoint == "" {
				return &usageError{errors.New("cluster apply requires --endpoint")}
			}
			clusterID := args[0]
			if !api.ValidAddressName(clusterID) {
				return &usageError{errors.New("cluster apply requires an explicit cluster ID")}
			}
			data, err := readManifestFile(manifestFile, api.MaxClusterApplyRequestBytes)
			if err != nil {
				return &usageError{err}
			}
			if len(data) > api.MaxClusterApplyRequestBytes {
				return &usageError{errors.New("manifest exceeds the cluster apply request size limit")}
			}
			declaration, err := manifest.ParseCluster(data)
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
			base, err := client.ClusterApplyBase(ctx, clusterID, token)
			if err != nil {
				return fmt.Errorf("read declaration base for cluster %q: %w", clusterID, err)
			}
			request := api.ClusterApplyRequest{BaseVersion: &base.Version, BaseRevisionID: base.RevisionID, Manifest: string(data)}
			if dryRun {
				if err := apiclient.CheckClusterApplyRequestSize(request); err != nil {
					return &usageError{err}
				}
				return printClusterApplyPlan(cmd.OutOrStdout(), clusterID, base, declaration)
			}
			receipt, err := client.SubmitClusterApply(ctx, clusterID, token, rand.Text(), request)
			if errors.Is(err, apiclient.ErrClusterApplyRequestTooLarge) {
				return &usageError{err}
			}
			if err != nil {
				return err
			}
			if _, err := fmt.Fprintln(cmd.OutOrStdout(), receipt.OperationID); err != nil {
				return fmt.Errorf("cluster apply accepted as %s, could not print operation ID: %w", receipt.OperationID, err)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&endpoint, "endpoint", "", "installation HTTPS endpoint")
	cmd.Flags().StringVar(&caFile, "ca-cert", "", "PEM CA certificates to trust in addition to system roots")
	cmd.Flags().StringVarP(&manifestFile, "file", "f", "cluster.yaml", "cluster declaration to apply")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "validate and print the plan without changing the cluster")
	return cmd
}

func printClusterApplyPlan(out io.Writer, clusterID string, base api.ClusterApplyBase, declaration *manifest.Cluster) error {
	revisionID := base.RevisionID
	if revisionID == "" {
		revisionID = "none"
	}
	if _, err := fmt.Fprintf(out, "Cluster: %s\nBase revision: %s (version %d)\nRuntime: %q\nLocations: %d\n",
		clusterID, revisionID, base.Version, declaration.Runtime.Engine, len(declaration.Locations)); err != nil {
		return err
	}
	for _, name := range slices.Sorted(maps.Keys(declaration.Locations)) {
		if _, err := fmt.Fprintf(out, "  %q\n", name); err != nil {
			return err
		}
	}
	return nil
}
