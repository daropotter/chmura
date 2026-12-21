package cli

import (
	"context"

	"github.com/spf13/cobra"

	"github.com/daropotter/chmura/internal/apiclient"
)

func newClusterCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "cluster", Short: "Manage installation clusters"}
	cmd.AddCommand(newRegistrationCmd("cluster", "Register an empty cluster",
		func(ctx context.Context, client *apiclient.Client, name, token, key string) (string, error) {
			cluster, err := client.CreateCluster(ctx, name, token, key)
			return cluster.ID, err
		}))
	cmd.AddCommand(newClusterApplyCmd())
	return cmd
}
