package cli

import (
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"unicode"

	"github.com/spf13/cobra"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/apiclient"
)

func newClusterCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "cluster", Short: "Manage installation clusters"}
	cmd.AddCommand(newClusterCreateCmd())
	return cmd
}

func newClusterCreateCmd() *cobra.Command {
	var endpoint, caFile, key string
	cmd := &cobra.Command{
		Use:   "create <name>",
		Short: "Register an empty cluster",
		Args:  usageArgs(cobra.ExactArgs(1)),
		RunE: func(cmd *cobra.Command, args []string) error {
			if endpoint == "" {
				return &usageError{errors.New("cluster create requires --endpoint")}
			}
			name := args[0]
			if !api.ValidClusterName(name) {
				return &usageError{errors.New("cluster create requires a single name without whitespace or address separators")}
			}
			idempotencyKey := key
			if !cmd.Flags().Changed("idempotency-key") {
				idempotencyKey = rand.Text()
			} else if key == "" || strings.TrimSpace(key) != key || strings.ContainsFunc(key, unicode.IsControl) {
				return &usageError{errors.New("--idempotency-key requires a nonempty value without surrounding whitespace or control characters")}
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
			cluster, err := client.CreateCluster(ctx, name, token, idempotencyKey)
			if errors.Is(err, apiclient.ErrClusterRequestTooLarge) {
				return &usageError{err}
			}
			if err != nil {
				return err
			}
			_, err = fmt.Fprintln(cmd.OutOrStdout(), cluster.ID)
			return err
		},
	}
	cmd.Flags().StringVar(&endpoint, "endpoint", "", "installation HTTPS endpoint")
	cmd.Flags().StringVar(&caFile, "ca-cert", "", "PEM CA certificates to trust in addition to system roots")
	cmd.Flags().StringVar(&key, "idempotency-key", "", "stable request key for retrying cluster creation")
	return cmd
}
