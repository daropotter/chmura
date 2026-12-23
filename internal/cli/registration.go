package cli

import (
	"context"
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

func newRegistrationCmd(resource, short string, register func(context.Context, *apiclient.Client, string, string, string) (string, error)) *cobra.Command {
	var endpoint, caFile, key string
	cmd := &cobra.Command{
		Use:   "create <name>",
		Short: short,
		Args: usageArgs(func(cmd *cobra.Command, args []string) error {
			if err := cobra.ExactArgs(1)(cmd, args); err != nil {
				return err
			}
			if !api.ValidAddressName(args[0]) {
				return fmt.Errorf("%s create requires a single name without whitespace or address separators", resource)
			}
			return nil
		}),
		RunE: func(cmd *cobra.Command, args []string) error {
			if endpoint == "" {
				return &usageError{fmt.Errorf("%s create requires --endpoint", resource)}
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
			id, err := register(ctx, client, args[0], token, idempotencyKey)
			if errors.Is(err, apiclient.ErrRegistrationRequestTooLarge) {
				return &usageError{err}
			}
			if err != nil {
				return err
			}
			_, err = fmt.Fprintln(cmd.OutOrStdout(), id)
			return err
		},
	}
	cmd.Flags().StringVar(&endpoint, "endpoint", "", "installation HTTPS endpoint")
	cmd.Flags().StringVar(&caFile, "ca-cert", "", "PEM CA certificates to trust in addition to system roots")
	cmd.Flags().StringVar(&key, "idempotency-key", "", "stable request key for retrying "+resource+" creation")
	return cmd
}
