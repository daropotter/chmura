// Package servercmd implements the chmura-server command line.
package servercmd

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/daropotter/chmura/internal/identity"
	"github.com/daropotter/chmura/internal/server"
	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
	"github.com/daropotter/chmura/internal/version"
)

type usageError struct{ error }

func noArgs(cmd *cobra.Command, args []string) error {
	if err := cobra.NoArgs(cmd, args); err != nil {
		return &usageError{err}
	}
	return nil
}

// Execute runs the server command and returns the documented process exit code.
func Execute(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	root := &cobra.Command{
		Use: "chmura-server", Short: "Run the Chmura control plane",
		Version: version.Version, SilenceErrors: true, SilenceUsage: true,
	}
	root.CompletionOptions.DisableDefaultCmd = true
	root.SetVersionTemplate("{{.Version}}\n")
	root.Flags().Bool("version", false, "version for chmura-server")
	root.SetFlagErrorFunc(func(_ *cobra.Command, err error) error { return &usageError{err} })
	root.AddCommand(&cobra.Command{
		Use: "version", Short: "Print the version", Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			_, err := fmt.Fprintln(cmd.OutOrStdout(), version.Version)
			return err
		},
	})
	root.AddCommand(newServeCmd(), newInitCmd())
	root.SetArgs(args)
	root.SetOut(stdout)
	root.SetErr(stderr)
	err := root.ExecuteContext(ctx)
	if err == nil {
		return 0
	}
	fmt.Fprintln(stderr, "Error:", err)
	if errors.Is(err, context.Canceled) {
		return 130
	}
	if errors.Is(err, state.ErrConflict) {
		return 3
	}
	var usage *usageError
	if errors.As(err, &usage) || strings.HasPrefix(err.Error(), "unknown command") {
		return 2
	}
	return 1
}

func newServeCmd() *cobra.Command {
	var address, profile, certFile, keyFile, statePath, deployConfigPath string
	var nodeCACert, nodeCAKey, agentAddress string
	cmd := &cobra.Command{
		Use: "serve", Short: "Serve the control-plane API over HTTPS", Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) (result error) {
			if certFile == "" || keyFile == "" {
				return &usageError{errors.New("serve requires --tls-cert and --tls-key")}
			}
			if cmd.Flags().Changed("state") && !filepath.IsAbs(statePath) {
				return &usageError{errors.New("--state requires an absolute disk path")}
			}
			if cmd.Flags().Changed("deploy-config") && (strings.TrimSpace(deployConfigPath) == "" || statePath == "") {
				return &usageError{errors.New("--deploy-config requires a path and --state")}
			}
			configureNodeCA := cmd.Flags().Changed("node-ca-cert") || cmd.Flags().Changed("node-ca-key")
			if configureNodeCA && (nodeCACert == "" || nodeCAKey == "" || statePath == "") {
				return &usageError{errors.New("node certificate issuance requires --node-ca-cert, --node-ca-key and --state")}
			}
			if cmd.Flags().Changed("agent-listen") && (agentAddress == "" || !configureNodeCA) {
				return &usageError{errors.New("--agent-listen requires an address, --node-ca-cert, --node-ca-key and --state")}
			}
			handler, err := server.NewHandler(profile)
			if err != nil {
				return &usageError{err}
			}
			certificate, err := tls.LoadX509KeyPair(certFile, keyFile)
			if err != nil {
				return fmt.Errorf("load TLS certificate: %w", err)
			}
			var nodeIssuer *identity.NodeCertificateIssuer
			if configureNodeCA {
				nodeIssuer, err = identity.LoadNodeCertificateIssuer(nodeCACert, nodeCAKey)
				if err != nil {
					return err
				}
			}
			var worker server.DeployWorker
			var agentNodes *sqlite.Store
			var contacts server.NodeContacts
			if cmd.Flags().Changed("state") {
				database, err := sqlite.Open(cmd.Context(), statePath)
				if err != nil {
					return err
				}
				defer func() { result = errors.Join(result, database.Close()) }()
				agentNodes = database
				server.RegisterClusterRoutes(handler, database)
				server.RegisterClusterApplyRoutes(handler, database)
				server.RegisterNodeJoinTokenRoute(handler, database)
				server.RegisterNodeJoinRoute(handler, database, nodeIssuer)
				server.RegisterSpaceRoutes(handler, database)
				server.RegisterProjectRoutes(handler, database)
				server.RegisterDeployRoutes(handler, database)
				server.RegisterProjectStatusRoute(handler, database, &contacts)
				server.RegisterOperationRoute(handler, database, &contacts)
				server.RegisterOperationEventsRoute(cmd.Context(), handler, database, &contacts)
				if deployConfigPath != "" {
					worker, err = configureProjectDeploy(cmd.Context(), handler, database, deployConfigPath, agentAddress != "", &contacts)
					if err != nil {
						return err
					}
				}
			}
			listener, err := net.Listen("tcp", address)
			if err != nil {
				return err
			}
			defer listener.Close()
			if _, err := fmt.Fprintf(cmd.OutOrStdout(), "Listening on https://%s\n", listener.Addr()); err != nil {
				return err
			}
			if deployConfigPath != "" {
				ctx, cancel := context.WithCancel(cmd.Context())
				done := make(chan error, 1)
				go func() {
					done <- worker.Run(ctx, time.Second, func(err error) {
						_, _ = fmt.Fprintln(cmd.ErrOrStderr(), "Deploy worker:", err)
					})
				}()
				defer func() {
					cancel()
					if err := <-done; err != nil && !errors.Is(err, ctx.Err()) {
						result = errors.Join(result, err)
					}
				}()
			}
			if agentAddress == "" {
				return server.Serve(cmd.Context(), listener, handler, certificate)
			}
			agentListener, err := net.Listen("tcp", agentAddress)
			if err != nil {
				return err
			}
			defer agentListener.Close()
			if _, err := fmt.Fprintf(cmd.OutOrStdout(), "Agent channel listening on %s\n", agentListener.Addr()); err != nil {
				return err
			}
			// Either listener stopping ends the other, so the process never serves half of its surface.
			ctx, cancel := context.WithCancel(cmd.Context())
			defer cancel()
			agents := make(chan error, 1)
			go func() {
				agents <- server.ServeAgents(ctx, agentListener, certificate, nodeIssuer.ClientCAs(), agentNodes, &contacts)
				cancel()
			}()
			err = server.Serve(ctx, listener, handler, certificate)
			cancel()
			agentErr := <-agents
			if cmd.Context().Err() == nil && agentErr != nil && !errors.Is(agentErr, context.Canceled) {
				return fmt.Errorf("agent channel: %w", agentErr)
			}
			return err
		},
	}
	cmd.Flags().StringVar(&address, "listen", "127.0.0.1:7443", "HTTPS listening address")
	cmd.Flags().StringVar(&profile, "profile", "production", "installation profile: production or dev")
	cmd.Flags().StringVar(&certFile, "tls-cert", "", "PEM certificate file")
	cmd.Flags().StringVar(&keyFile, "tls-key", "", "PEM private key file")
	cmd.Flags().StringVar(&statePath, "state", "", "Absolute path to the single-mode state database")
	cmd.Flags().StringVar(&deployConfigPath, "deploy-config", "", "JSON configuration for a single project's deploy worker")
	cmd.Flags().StringVar(&nodeCACert, "node-ca-cert", "", "PEM CA certificate for node client certificates")
	cmd.Flags().StringVar(&nodeCAKey, "node-ca-key", "", "PEM CA signing key for node client certificates")
	cmd.Flags().StringVar(&agentAddress, "agent-listen", "", "gRPC listening address for enrolled agents; requires the node CA")
	return cmd
}
