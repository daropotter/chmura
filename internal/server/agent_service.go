package server

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"slices"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/daropotter/chmura/internal/api/agentv1"
	"github.com/daropotter/chmura/internal/identity"
	"github.com/daropotter/chmura/internal/state"
)

// desiredStateInterval bounds how long a change of a node's assignments waits
// before an open session delivers it.
const desiredStateInterval = time.Second

type nodeStore interface {
	GetNode(context.Context, string) (state.Node, error)
	ListNodeAssignments(context.Context, string) ([]state.NodeAssignment, error)
	ListNodeRetirements(context.Context, string) ([]state.NodeAssignment, error)
	RecordNodeRetirement(context.Context, string, int64, bool) error
	assignmentReportStore
}

// AgentTransportCredentials serves the agent channel over TLS 1.3 and admits
// only clients that present a certificate trusted by the node CA.
func AgentTransportCredentials(certificate tls.Certificate, nodeCAs *x509.CertPool) credentials.TransportCredentials {
	return credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{certificate},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    nodeCAs,
		MinVersion:   tls.VersionTLS13,
	})
}

type agentService struct {
	agentv1.UnimplementedAgentServiceServer
	nodes    nodeStore
	sessions *agentSessions
	contacts *NodeContacts
	// closing ends open sessions when the server shuts down. Nil never fires.
	closing <-chan struct{}
}

// NewAgentService answers agent calls for enrolled nodes. It takes the caller
// from the verified client certificate, so it must be served with
// AgentTransportCredentials.
func NewAgentService(nodes nodeStore) agentv1.AgentServiceServer {
	return agentService{nodes: nodes, sessions: newAgentSessions()}
}

func (s agentService) Handshake(ctx context.Context, _ *agentv1.HandshakeRequest) (*agentv1.HandshakeResponse, error) {
	node, err := s.authenticatedNode(ctx)
	if err != nil {
		return nil, err
	}
	return &agentv1.HandshakeResponse{NodeId: node.ID, ClusterId: node.ClusterID, Location: node.Location}, nil
}

// Session keeps one authenticated node connected, answers its heartbeats,
// records its assignment reports, and sends its complete desired state at the
// start and after every change.
// A node has one session at a time: a new one ends the previous with Aborted.
func (s agentService) Session(stream grpc.BidiStreamingServer[agentv1.SessionRequest, agentv1.SessionResponse]) error {
	ctx := stream.Context()
	node, err := s.authenticatedNode(ctx)
	if err != nil {
		return err
	}
	replaced, release := s.sessions.claim(node.ID)
	defer release()
	type received struct {
		request *agentv1.SessionRequest
		err     error
	}
	requests := make(chan received)
	go func() {
		for {
			request, err := stream.Recv()
			if err == nil {
				s.contacts.record(node.ID)
			}
			select {
			case requests <- received{request, err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	var delivered [2][]deliveredAssignment
	var assignments []state.NodeAssignment
	deliver := func(first bool) error {
		var err error
		if assignments, err = s.nodes.ListNodeAssignments(ctx, node.ID); err != nil {
			return sessionError(ctx, err, "could not read the node's assignments")
		}
		retirements, err := s.nodes.ListNodeRetirements(ctx, node.ID)
		if err != nil {
			return sessionError(ctx, err, "could not read the node's retirements")
		}
		// A version names one immutable assignment, so equal versions mean equal
		// work, except that a retirement may stop keeping its logs. The agent
		// already knows the process facts of its own session.
		current := [2][]deliveredAssignment{deliveredAssignments(assignments), deliveredAssignments(retirements)}
		if !first && slices.Equal(current[0], delivered[0]) && slices.Equal(current[1], delivered[1]) {
			return nil
		}
		desired := &agentv1.DesiredState{}
		if desired.Assignments, err = s.assignmentMessages(ctx, assignments); err != nil {
			return sessionError(ctx, err, "could not read the process of an assignment")
		}
		if desired.Retirements, err = s.assignmentMessages(ctx, retirements); err != nil {
			return sessionError(ctx, err, "could not read the process of a retirement")
		}
		delivered = current
		return stream.Send(&agentv1.SessionResponse{Message: &agentv1.SessionResponse_DesiredState{DesiredState: desired}})
	}
	if err := deliver(true); err != nil {
		return err
	}
	changes := time.NewTicker(desiredStateInterval)
	defer changes.Stop()
	for {
		select {
		case <-changes.C:
			if err := deliver(false); err != nil {
				return err
			}
		case <-s.closing:
			return status.Error(codes.Unavailable, "the server is shutting down")
		case <-replaced:
			return status.Error(codes.Aborted, "a newer session of this node replaced this one")
		case next := <-requests:
			if errors.Is(next.err, io.EOF) {
				return nil
			}
			if next.err != nil {
				return next.err
			}
			if report := next.request.GetAssignmentReport(); report != nil {
				recorded, err := recordAssignmentReport(ctx, s.nodes, node.ID, report)
				if err != nil {
					return sessionError(ctx, err, "could not record the assignment report")
				}
				result := &agentv1.AssignmentReportResult{Version: report.GetVersion(), Recorded: recorded}
				if err := stream.Send(&agentv1.SessionResponse{Message: &agentv1.SessionResponse_AssignmentReportResult{AssignmentReportResult: result}}); err != nil {
					return err
				}
				continue
			}
			if report := next.request.GetRetirementReport(); report != nil {
				// A report that does not match leaves the desired state as it is,
				// which tells the agent what still holds.
				err := s.nodes.RecordNodeRetirement(ctx, node.ID, report.GetVersion(), report.GetLogsKept())
				if err != nil && !errors.Is(err, state.ErrConflict) && !errors.Is(err, state.ErrNotFound) {
					return sessionError(ctx, err, "could not record the retirement report")
				}
				continue
			}
			heartbeat := next.request.GetHeartbeat()
			if heartbeat == nil {
				continue
			}
			s.contacts.recordProblems(node.ID, assignments, heartbeat.GetStartProblems())
			ack := &agentv1.SessionResponse{Message: &agentv1.SessionResponse_HeartbeatAck{HeartbeatAck: &agentv1.HeartbeatAck{}}}
			if err := stream.Send(ack); err != nil {
				return err
			}
		}
	}
}

type deliveredAssignment struct {
	version  int64
	keepLogs bool
}

func deliveredAssignments(assignments []state.NodeAssignment) []deliveredAssignment {
	delivered := make([]deliveredAssignment, 0, len(assignments))
	for _, assignment := range assignments {
		delivered = append(delivered, deliveredAssignment{assignment.Version, assignment.KeepLogs})
	}
	return delivered
}

// assignmentMessages adds the recorded process to each assignment.
func (s agentService) assignmentMessages(ctx context.Context, assignments []state.NodeAssignment) ([]*agentv1.Assignment, error) {
	var messages []*agentv1.Assignment
	for _, assignment := range assignments {
		generation := assignment.Generation
		message := &agentv1.Assignment{Version: assignment.Version, ProjectId: generation.Scope, SlotId: generation.SlotID,
			GenerationId: generation.ID, OperationId: generation.OperationID, Intent: generation.Intent, KeepLogs: assignment.KeepLogs}
		process, err := s.nodes.GetProcess(ctx, generation.Scope, generation.SlotID, generation.ID)
		if err == nil {
			message.RecordedProcess = &agentv1.RecordedProcess{Identity: process.Identity, StartedAt: timestamppb.New(process.StartedAt),
				EverReady: process.EverReady, Failed: process.Terminal != nil}
		} else if !errors.Is(err, state.ErrNotFound) {
			return nil, err
		}
		messages = append(messages, message)
	}
	return messages, nil
}

// sessionError hides internal details from the agent but keeps cancellation and
// errors that already carry a status.
func sessionError(ctx context.Context, err error, message string) error {
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Error(codes.Internal, message)
}

// authenticatedNode binds the verified certificate to its enrollment record.
// The node URI selects the record and the certificate key must be the enrolled key.
func (s agentService) authenticatedNode(ctx context.Context) (state.Node, error) {
	rejected := status.Error(codes.Unauthenticated, "an enrolled node client certificate is required")
	caller, ok := peer.FromContext(ctx)
	if !ok {
		return state.Node{}, rejected
	}
	info, ok := caller.AuthInfo.(credentials.TLSInfo)
	if !ok || len(info.State.VerifiedChains) == 0 || len(info.State.VerifiedChains[0]) == 0 {
		return state.Node{}, rejected
	}
	leaf := info.State.VerifiedChains[0][0]
	id, ok := identity.NodeIDFromCertificate(leaf)
	if !ok {
		return state.Node{}, rejected
	}
	// Re-encode the key as enrollment did, so both sides hash the same bytes.
	key, err := x509.MarshalPKIXPublicKey(leaf.PublicKey)
	if err != nil {
		return state.Node{}, rejected
	}
	node, err := s.nodes.GetNode(ctx, id)
	if errors.Is(err, state.ErrNotFound) {
		return state.Node{}, rejected
	}
	if err != nil {
		if ctx.Err() != nil {
			return state.Node{}, status.FromContextError(ctx.Err()).Err()
		}
		return state.Node{}, status.Error(codes.Internal, "could not read the node enrollment")
	}
	if node.PublicKeyDigest != sha256.Sum256(key) {
		return state.Node{}, rejected
	}
	s.contacts.record(node.ID)
	return node, nil
}

// ServeAgents owns listener and serves the agent channel until ctx is
// canceled, and records in contacts when it hears from a node. Cancellation ends open sessions, and in-flight calls get a bounded
// time to finish before their connections are closed.
func ServeAgents(ctx context.Context, listener net.Listener, certificate tls.Certificate, nodeCAs *x509.CertPool, nodes nodeStore, contacts *NodeContacts) error {
	srv := grpc.NewServer(grpc.Creds(AgentTransportCredentials(certificate, nodeCAs)))
	agentv1.RegisterAgentServiceServer(srv, agentService{nodes: nodes, sessions: newAgentSessions(), contacts: contacts, closing: ctx.Done()})
	done := make(chan error, 1)
	go func() { done <- srv.Serve(listener) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		drained := make(chan struct{})
		go func() {
			srv.GracefulStop()
			close(drained)
		}()
		select {
		case <-drained:
		case <-time.After(5 * time.Second):
			srv.Stop()
			<-drained
		}
		<-done
		return ctx.Err()
	}
}
