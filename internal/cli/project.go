package cli

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/spf13/cobra"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/apiclient"
)

func newProjectCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "project", Short: "Manage projects in existing spaces"}
	create := newRegistrationCmd("project", "Register a project in an existing space",
		func(ctx context.Context, client *apiclient.Client, target, token, key string) (string, error) {
			spaceID, name, _ := strings.Cut(target, "/")
			project, err := client.CreateProject(ctx, spaceID, name, token, key)
			if err != nil {
				return "", fmt.Errorf("create project %q in space %q: %w", name, spaceID, err)
			}
			return project.ID, nil
		})
	create.Use = "create <space-id>/<name>"
	create.Args = usageArgs(func(cmd *cobra.Command, args []string) error {
		if err := cobra.ExactArgs(1)(cmd, args); err != nil {
			return err
		}
		spaceID, name, _ := strings.Cut(args[0], "/")
		if !api.ValidAddressName(spaceID) || !api.ValidAddressName(name) {
			return errors.New("project create requires an explicit <space-id>/<name> address")
		}
		return nil
	})
	cmd.AddCommand(create)
	return cmd
}
