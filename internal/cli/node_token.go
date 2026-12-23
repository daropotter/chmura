package cli

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/spf13/cobra"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/apiclient"
	"github.com/daropotter/chmura/internal/identity"
)

func newNodeCmd() *cobra.Command {
	node := &cobra.Command{Use: "node", Short: "Manage installation nodes"}
	token := &cobra.Command{Use: "token", Short: "Manage node join tokens"}
	token.AddCommand(newNodeTokenCreateCmd())
	node.AddCommand(token)
	return node
}

func newNodeTokenCreateCmd() *cobra.Command {
	var endpoint, caFile, clusterID, location, path string
	var ttl time.Duration
	cmd := &cobra.Command{
		Use:   "create",
		Short: "Issue a node join token and save it to a private file",
		Args:  usageArgs(cobra.NoArgs),
		RunE: func(cmd *cobra.Command, _ []string) error {
			if endpoint == "" || !api.ValidAddressName(clusterID) || strings.TrimSpace(location) == "" || !utf8.ValidString(location) || path == "" || ttl <= 0 {
				return &usageError{errors.New("node token create requires --endpoint, --cluster, --location, --token-file and a positive --ttl")}
			}
			admin, err := installationToken()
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
			return issueNodeJoinToken(ctx, client, cmd.OutOrStdout(), admin, clusterID, location, path, ttl)
		},
	}
	cmd.Flags().StringVar(&endpoint, "endpoint", "", "installation HTTPS endpoint")
	cmd.Flags().StringVar(&caFile, "ca-cert", "", "PEM CA certificates to trust in addition to system roots")
	cmd.Flags().StringVar(&clusterID, "cluster", "", "stable ID of an existing cluster")
	cmd.Flags().StringVar(&location, "location", "", "location declared in the cluster")
	cmd.Flags().StringVar(&path, "token-file", "", "new private file for the bearer token")
	cmd.Flags().DurationVar(&ttl, "ttl", 0, "token lifetime, such as 15m")
	return cmd
}

func issueNodeJoinToken(ctx context.Context, client *apiclient.Client, out io.Writer, admin, clusterID, location, path string, ttl time.Duration) (result error) {
	token, digest := identity.GenerateNodeJoinToken()
	staged, err := stageNodeJoinToken(path, token)
	if err != nil {
		return &usageError{err}
	}
	retain := false
	defer func() {
		if !retain {
			if err := os.Remove(staged); err != nil && !errors.Is(err, os.ErrNotExist) {
				result = errors.Join(result, fmt.Errorf("remove private token file: %w", err))
			}
		}
	}()
	request := api.IssueNodeJoinTokenRequest{
		Location: location, TokenDigest: hex.EncodeToString(digest[:]), ExpiresAt: time.Now().UTC().Add(ttl),
	}
	issued, err := client.IssueNodeJoinToken(ctx, clusterID, admin, rand.Text(), request)
	if errors.Is(err, apiclient.ErrRegistrationRequestTooLarge) {
		return &usageError{err}
	}
	if err != nil {
		var status *apiclient.HTTPStatusError
		if errors.As(err, &status) && status.StatusCode >= 400 && status.StatusCode < 500 && status.StatusCode != http.StatusRequestTimeout {
			return err
		}
		retain = true
		return fmt.Errorf("issuance could not be confirmed; token file retained at %q: %w", staged, err)
	}
	// Publishing via a hard link preserves the private mode and refuses to replace
	// a path that appeared after the initial check.
	if err := os.Link(staged, path); err != nil {
		retain = true
		return fmt.Errorf("token %s was issued and is available at %q: %w", issued.ID, staged, err)
	}
	if _, err := fmt.Fprintln(out, issued.ID); err != nil {
		return fmt.Errorf("token %s was saved to %q; could not print issuance ID: %w", issued.ID, path, err)
	}
	return nil
}

func stageNodeJoinToken(path, token string) (string, error) {
	if _, err := os.Lstat(path); err == nil {
		return "", fmt.Errorf("token file %q already exists", path)
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("check token file: %w", err)
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".chmura-node-token-*")
	if err != nil {
		return "", fmt.Errorf("create private token file: %w", err)
	}
	_, writeErr := file.WriteString(token + "\n")
	if err := errors.Join(writeErr, file.Sync(), file.Close()); err != nil {
		return "", errors.Join(fmt.Errorf("write private token file: %w", err), os.Remove(file.Name()))
	}
	return file.Name(), nil
}
