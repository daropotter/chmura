package agentcmd

import (
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/api/agentv1"
	"github.com/daropotter/chmura/internal/apiclient"
	"github.com/daropotter/chmura/internal/engine/k3s"
	"github.com/daropotter/chmura/internal/version"
)

const handshakeTimeout = 30 * time.Second

func newConnectCmd() *cobra.Command {
	var address, caPath, directory, kubeconfig string
	var interval, minDelay, maxDelay time.Duration
	cmd := &cobra.Command{
		Use: "connect", Short: "Connect this enrolled node to its installation",
		Args: func(cmd *cobra.Command, args []string) error {
			if err := cobra.NoArgs(cmd, args); err != nil {
				return &usageError{err}
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := cmd.Context().Err(); err != nil {
				return err
			}
			if address == "" || directory == "" {
				return &usageError{errors.New("connect requires --address and --identity-dir")}
			}
			if interval <= 0 {
				return &usageError{errors.New("--heartbeat-interval must be positive")}
			}
			var roots *x509.CertPool
			if caPath != "" {
				var err error
				if roots, err = apiclient.RootsWithCA(caPath); err != nil {
					return &usageError{err}
				}
			}
			if minDelay <= 0 || maxDelay < minDelay {
				return &usageError{errors.New("--reconnect-delay must be positive and at most --reconnect-max-delay")}
			}
			var supervisor *k3s.Supervisor
			if cmd.Flags().Changed("kubeconfig") {
				client, err := k3s.ClientFromKubeconfig(kubeconfig)
				if err != nil {
					return &usageError{err}
				}
				supervisor = &k3s.Supervisor{Resolver: k3s.Resolver{Client: client}, Late: &k3s.LateChecks{}}
			}
			ctx, stop := context.WithCancel(cmd.Context())
			diagnostics := &lockedWriter{writer: cmd.ErrOrStderr()}
			work := newNodeWork(ctx, supervisor, diagnostics)
			defer work.running.Wait()
			defer stop()
			session := 0
			attempt := func(ctx context.Context) (bool, error) {
				session++
				return connectOnce(ctx, address, directory, roots, interval, cmd.OutOrStdout(), work, session)
			}
			return keepConnected(ctx, attempt, minDelay, maxDelay, diagnostics)
		},
	}
	cmd.Flags().StringVar(&address, "address", "", "Agent channel address of the installation (host:port)")
	cmd.Flags().StringVar(&caPath, "ca-cert", "", "PEM CA certificates to trust in addition to system roots")
	cmd.Flags().StringVar(&kubeconfig, "kubeconfig", "", "Kubeconfig for the k3s API; without it the agent connects but runs no work")
	cmd.Flags().DurationVar(&interval, "heartbeat-interval", 15*time.Second, "Time between heartbeats; the session is lost after three unanswered intervals")
	cmd.Flags().DurationVar(&minDelay, "reconnect-delay", time.Second, "First delay before reconnecting; it doubles after each failed attempt")
	cmd.Flags().DurationVar(&maxDelay, "reconnect-max-delay", time.Minute, "Largest delay between reconnection attempts")
	cmd.Flags().StringVar(&directory, "identity-dir", "", "Private directory holding this node's key and enrollment receipt")
	return cmd
}

// keepConnected runs attempt until ctx is canceled. The first connection must
// succeed, so a misconfigured agent fails at once. After that, a lost
// connection is retried with a doubling, jittered delay, and only an error
// that retrying cannot fix ends the agent.
func keepConnected(ctx context.Context, attempt func(context.Context) (bool, error), minDelay, maxDelay time.Duration, diagnostics io.Writer) error {
	connected, delay := false, minDelay
	for {
		established, err := attempt(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if established {
			connected, delay = true, minDelay
		}
		if !connected || !transient(err) {
			return err
		}
		// Jitter spreads the reconnections of agents that lost the same server.
		wait := delay/2 + rand.N(delay/2+1)
		fmt.Fprintf(diagnostics, "Connection lost: %v. Reconnecting in %s.\n", err, wait.Round(time.Millisecond))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
		delay = min(2*delay, maxDelay)
	}
}

// transient reports whether a new connection attempt can fix err: the stream
// ended, the peer went silent, or the call failed for a reason other than a
// rejected request.
func transient(err error) bool {
	if errors.Is(err, errSilentSession) || errors.Is(err, io.EOF) {
		return true
	}
	var rpc interface{ GRPCStatus() *status.Status }
	if !errors.As(err, &rpc) {
		return false
	}
	switch rpc.GRPCStatus().Code() {
	case codes.Unauthenticated, codes.PermissionDenied, codes.InvalidArgument, codes.FailedPrecondition, codes.Unimplemented:
		return false
	}
	return true
}

// connectOnce loads the saved identity, completes the handshake, and runs one
// session. It reports whether the session was established before it ended.
func connectOnce(ctx context.Context, address, directory string, roots *x509.CertPool, interval time.Duration, out io.Writer, work *nodeWork, session int) (bool, error) {
	certificate, receipt, err := loadNodeIdentity(directory)
	if err != nil {
		return false, err
	}
	connection, err := grpc.NewClient(address, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
		RootCAs: roots, Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS13,
	})))
	if err != nil {
		return false, &usageError{fmt.Errorf("invalid agent channel address: %w", err)}
	}
	defer connection.Close()
	client := agentv1.NewAgentServiceClient(connection)
	handshake, cancel := context.WithTimeout(ctx, handshakeTimeout)
	defer cancel()
	assignment, err := client.Handshake(handshake, &agentv1.HandshakeRequest{AgentVersion: version.Version})
	if err != nil {
		return false, fmt.Errorf("agent handshake: %w", err)
	}
	if assignment.GetNodeId() != receipt.ID || assignment.GetClusterId() != receipt.ClusterID || assignment.GetLocation() != receipt.Location {
		return false, errors.New("installation returned an assignment that differs from this node's enrollment")
	}
	if _, err := fmt.Fprintf(out, "Connected node %s (cluster %s, location %s)\n", receipt.ID, receipt.ClusterID, receipt.Location); err != nil {
		return false, err
	}
	return true, runSession(ctx, client, interval, work, session)
}

var (
	errSilentSession = errors.New("the installation stopped acknowledging heartbeats")
	// errSessionReplaced is final: reconnecting would take the node back from
	// the process that replaced this one, and the two would alternate forever.
	errSessionReplaced = errors.New("another agent process connected with this node's identity")
)

// lockedWriter lets the connection and the node's work share one writer.
type lockedWriter struct {
	mu     sync.Mutex
	writer io.Writer
}

func (w *lockedWriter) Write(data []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.writer.Write(data)
}

// runSession carries desired state to the node's work and its reports back. It
// keeps the session open until ctx is canceled or the connection is lost. A
// connection counts as lost when the stream ends or when no heartbeat is
// acknowledged for three intervals, which also covers a peer that stays
// connected but silent.
func runSession(ctx context.Context, client agentv1.AgentServiceClient, interval time.Duration, work *nodeWork, session int) error {
	sessionCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := client.Session(sessionCtx)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("open agent session: %w", err)
	}
	responses := make(chan *agentv1.SessionResponse)
	ended := make(chan error, 1)
	go func() {
		for {
			response, err := stream.Recv()
			if err != nil {
				ended <- err
				return
			}
			select {
			case responses <- response:
			case <-sessionCtx.Done():
				return
			}
		}
	}()
	// A failed send ends the stream, and Recv then reports why.
	sendHeartbeat := func(onlyChanged bool) {
		if heartbeat := work.heartbeat(onlyChanged); heartbeat != nil {
			_ = stream.Send(&agentv1.SessionRequest{Message: &agentv1.SessionRequest_Heartbeat{Heartbeat: heartbeat}})
		}
	}
	beat := time.NewTicker(interval)
	defer beat.Stop()
	silence := time.NewTimer(3 * interval)
	defer silence.Stop()
	sendReports := func() {
		for _, report := range work.unsent(session) {
			_ = stream.Send(&agentv1.SessionRequest{Message: &agentv1.SessionRequest_AssignmentReport{AssignmentReport: report}})
		}
		for _, report := range work.unsentRetirements(session) {
			_ = stream.Send(&agentv1.SessionRequest{Message: &agentv1.SessionRequest_RetirementReport{RetirementReport: report}})
		}
		sendHeartbeat(true)
	}
	sendReports()
	assigned := false
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-ended:
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if status.Code(err) == codes.Aborted {
				return errSessionReplaced
			}
			return fmt.Errorf("agent session ended: %w", err)
		case <-silence.C:
			return fmt.Errorf("agent session lost: %w", errSilentSession)
		case response := <-responses:
			switch {
			case response.GetHeartbeatAck() != nil:
				silence.Reset(3 * interval)
			case response.GetDesiredState() != nil:
				work.apply(response.GetDesiredState())
				// The first one waits for the assignments, so that it lists all of them.
				sendHeartbeat(assigned)
				assigned = true
			case response.GetAssignmentReportResult() != nil:
				work.answered(session, response.GetAssignmentReportResult())
			}
		case <-work.wake:
			sendReports()
		case <-beat.C:
			if assigned {
				sendHeartbeat(false)
			}
		}
	}
}

// loadNodeIdentity reads the key and certificate that join saved. It creates
// nothing: a node that has not joined is a configuration error.
func loadNodeIdentity(directory string) (tls.Certificate, api.NodeJoined, error) {
	missing := &usageError{errors.New("identity directory holds no enrollment; run chmura-agent join first")}
	dir, err := os.OpenRoot(filepath.Clean(directory))
	if errors.Is(err, os.ErrNotExist) {
		return tls.Certificate{}, api.NodeJoined{}, missing
	}
	if err != nil {
		return tls.Certificate{}, api.NodeJoined{}, fmt.Errorf("open identity directory: %w", err)
	}
	defer dir.Close()
	if info, err := dir.Stat("."); err != nil || info.Mode().Perm()&0o077 != 0 {
		return tls.Certificate{}, api.NodeJoined{}, &usageError{errors.New("identity directory requires no group or other permissions")}
	}
	keyData, keyErr := readPrivateFile(dir, joinKeyName, maxJoinFile)
	receiptData, receiptErr := readPrivateFile(dir, enrollmentName, maxJoinFile)
	if errors.Is(keyErr, os.ErrNotExist) || errors.Is(receiptErr, os.ErrNotExist) {
		return tls.Certificate{}, api.NodeJoined{}, missing
	}
	if err := errors.Join(keyErr, receiptErr); err != nil {
		return tls.Certificate{}, api.NodeJoined{}, fmt.Errorf("read node identity: %w", err)
	}
	var attempt joinKey
	var receipt api.NodeJoined
	if json.Unmarshal(keyData, &attempt) != nil || len(attempt.Seed) != ed25519.SeedSize || json.Unmarshal(receiptData, &receipt) != nil {
		return tls.Certificate{}, api.NodeJoined{}, errors.New("invalid saved node identity")
	}
	key := ed25519.NewKeyFromSeed(attempt.Seed)
	if err := validateJoinCertificate(receipt, key.Public().(ed25519.PublicKey)); err != nil {
		return tls.Certificate{}, api.NodeJoined{}, errors.New("saved node certificate is expired or does not match the saved key")
	}
	return tls.Certificate{Certificate: [][]byte{receipt.CertificateDER}, PrivateKey: key}, receipt, nil
}
