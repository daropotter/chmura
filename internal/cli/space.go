package cli

import (
	"context"
	"errors"
	"fmt"

	"github.com/spf13/cobra"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/apiclient"
)

func newSpaceCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "space", Short: "Manage installation spaces"}
	var clusterName string
	create := newRegistrationCmd("space", "Register an empty space in an existing cluster",
		func(ctx context.Context, client *apiclient.Client, name, token, key string) (string, error) {
			space, err := client.CreateSpace(ctx, token, key, api.CreateSpaceRequest{Name: name, ClusterName: clusterName})
			if err != nil {
				return "", fmt.Errorf("create space %q in cluster %q: %w", name, clusterName, err)
			}
			return space.ID, nil
		})
	create.Flags().StringVar(&clusterName, "cluster", "", "name of the existing installation cluster")
	create.PreRunE = func(_ *cobra.Command, _ []string) error {
		if !api.ValidAddressName(clusterName) {
			return &usageError{errors.New("space create requires --cluster with the name of an existing cluster")}
		}
		return nil
	}
	cmd.AddCommand(create)
	return cmd
}
