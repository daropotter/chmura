package servercmd

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	"github.com/daropotter/chmura/internal/api/agentv1"
	"github.com/daropotter/chmura/internal/identity"
	"github.com/daropotter/chmura/internal/server"
	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
)

func TestAgentHandshakeAuthenticatesTheEnrolledClientCertificate(t *testing.T) {
	ctx := context.Background()
	statePath, token, declaration := prepareNodeJoin(t)
	caCert, caKey, _ := writeNodeCAFixture(t)
	issuer, err := identity.LoadNodeCertificateIssuer(caCert, caKey)
	if err != nil {
		t.Fatal(err)
	}
	store, err := sqlite.Open(ctx, statePath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })

	public, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	spki, err := x509.MarshalPKIXPublicKey(public)
	if err != nil {
		t.Fatal(err)
	}
	tokenDigest, _ := identity.NodeJoinTokenDigest(token)
	enrollment, _, err := store.RedeemNodeJoinTokenWithCertificate(ctx, state.RedeemNodeJoinTokenRequest{
		TokenDigest: tokenDigest, PublicKeyDigest: sha256.Sum256(spki), IdempotencyKey: "join",
	}, func(node state.Node) ([]byte, error) { return issuer.Issue(node.ID, public) })
	if err != nil {
		t.Fatal(err)
	}
	node := enrollment.Node

	fixture := httptest.NewTLSServer(http.NotFoundHandler())
	defer fixture.Close()
	roots := x509.NewCertPool()
	roots.AddCert(fixture.Certificate())
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	agents := grpc.NewServer(grpc.Creds(server.AgentTransportCredentials(fixture.TLS.Certificates[0], issuer.ClientCAs())))
	agentv1.RegisterAgentServiceServer(agents, server.NewAgentService(store))
	go agents.Serve(listener)
	t.Cleanup(agents.Stop)

	handshake := func(t *testing.T, certificates ...tls.Certificate) (*agentv1.HandshakeResponse, error) {
		t.Helper()
		connection, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
			RootCAs: roots, Certificates: certificates, MinVersion: tls.VersionTLS13,
		})))
		if err != nil {
			t.Fatal(err)
		}
		defer connection.Close()
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		return agentv1.NewAgentServiceClient(connection).Handshake(ctx, &agentv1.HandshakeRequest{AgentVersion: "test"})
	}
	identityOf := func(der []byte, key ed25519.PrivateKey) tls.Certificate {
		return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
	}
	issue := func(t *testing.T, issuer *identity.NodeCertificateIssuer, nodeID string, public ed25519.PublicKey) []byte {
		t.Helper()
		der, err := issuer.Issue(nodeID, public)
		if err != nil {
			t.Fatal(err)
		}
		return der
	}

	session := func(t *testing.T, certificate tls.Certificate) grpc.BidiStreamingClient[agentv1.SessionRequest, agentv1.SessionResponse] {
		t.Helper()
		connection, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
			RootCAs: roots, Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS13,
		})))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { connection.Close() })
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		t.Cleanup(cancel)
		stream, err := agentv1.NewAgentServiceClient(connection).Session(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return stream
	}
	// The server may send desired state at any time, so tests wait for the message kind they need.
	receive := func(stream grpc.BidiStreamingClient[agentv1.SessionRequest, agentv1.SessionResponse], wanted func(*agentv1.SessionResponse) bool) (*agentv1.SessionResponse, error) {
		for {
			response, err := stream.Recv()
			if err != nil || wanted(response) {
				return response, err
			}
		}
	}
	isAck := func(response *agentv1.SessionResponse) bool { return response.GetHeartbeatAck() != nil }
	isState := func(response *agentv1.SessionResponse) bool { return response.GetDesiredState() != nil }
	heartbeat := &agentv1.SessionRequest{Message: &agentv1.SessionRequest_Heartbeat{Heartbeat: &agentv1.Heartbeat{}}}

	t.Run("session acknowledges heartbeats", func(t *testing.T) {
		stream := session(t, identityOf(enrollment.CertificateDER, key))
		for range 2 {
			if err := stream.Send(heartbeat); err != nil {
				t.Fatal(err)
			}
			if _, err := receive(stream, isAck); err != nil {
				t.Fatalf("heartbeat was not acknowledged: %v", err)
			}
		}
	})
	t.Run("session carries the node's desired state", func(t *testing.T) {
		space, _, err := store.CreateSpace(ctx, state.CreateSpaceRequest{Name: "production", ClusterID: declaration.ClusterID, IdempotencyKey: "space"})
		if err != nil {
			t.Fatal(err)
		}
		project, _, err := store.CreateProject(ctx, state.CreateProjectRequest{Name: "shop", SpaceID: space.ID, IdempotencyKey: "project"})
		if err != nil {
			t.Fatal(err)
		}
		admit := func(id string, base int64) {
			t.Helper()
			op, _, err := store.Accept(ctx, state.Submission{Scope: project.ID, IdempotencyKey: "operation-" + id, Kind: "deploy", Intent: []byte("{}")})
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := store.Update(ctx, state.OperationUpdate{Scope: project.ID, OperationID: op.ID, IdempotencyKey: "start",
				ExpectedVersion: op.Version, Status: state.OperationRunning}); err != nil {
				t.Fatal(err)
			}
			if _, _, err := store.AdmitGeneration(ctx, state.GenerationRequest{Scope: project.ID, SlotID: "web/0", ID: id, OperationID: op.ID,
				IdempotencyKey: "generation-" + id, ExpectedVersion: base, Intent: []byte("intent of " + id)}); err != nil {
				t.Fatal(err)
			}
		}
		assign := func(id string) {
			t.Helper()
			if _, _, err := store.AssignGeneration(ctx, state.AssignGenerationRequest{NodeID: node.ID, Scope: project.ID, SlotID: "web/0", GenerationID: id}); err != nil {
				t.Fatal(err)
			}
		}
		assignments := func(stream grpc.BidiStreamingClient[agentv1.SessionRequest, agentv1.SessionResponse]) []*agentv1.Assignment {
			t.Helper()
			response, err := receive(stream, isState)
			if err != nil {
				t.Fatalf("desired state was not delivered: %v", err)
			}
			return response.GetDesiredState().GetAssignments()
		}

		stream := session(t, identityOf(enrollment.CertificateDER, key))
		if got := assignments(stream); len(got) != 0 {
			t.Fatalf("node without assignments received %v", got)
		}
		admit("web-1", 0)
		assign("web-1")
		got := assignments(stream)
		if len(got) != 1 || got[0].GetVersion() != 1 || got[0].GetProjectId() != project.ID || got[0].GetSlotId() != "web/0" ||
			got[0].GetGenerationId() != "web-1" || string(got[0].GetIntent()) != "intent of web-1" {
			t.Fatalf("assignment made during the session was not delivered: %v", got)
		}
		// A new session has no memory of the previous one, so it starts from the complete state.
		stream = session(t, identityOf(enrollment.CertificateDER, key))
		if got := assignments(stream); len(got) != 1 || got[0].GetGenerationId() != "web-1" {
			t.Fatalf("new session did not start with the current state: %v", got)
		}
		admit("web-2", 1)
		if got := assignments(stream); len(got) != 0 {
			t.Fatalf("replaced generation is still assigned: %v", got)
		}
	})
	t.Run("newest session replaces the node's previous one", func(t *testing.T) {
		beat := func(stream grpc.BidiStreamingClient[agentv1.SessionRequest, agentv1.SessionResponse]) {
			t.Helper()
			if err := stream.Send(heartbeat); err != nil {
				t.Fatal(err)
			}
			if _, err := receive(stream, isAck); err != nil {
				t.Fatalf("heartbeat was not acknowledged: %v", err)
			}
		}
		_, otherDigest := identity.GenerateNodeJoinToken()
		if _, _, err := store.IssueNodeJoinToken(ctx, state.IssueNodeJoinTokenRequest{
			ClusterID: declaration.ClusterID, Location: "room-a", TokenDigest: otherDigest,
			IdempotencyKey: "issue-other-token", ExpiresAt: time.Now().Add(time.Hour),
		}); err != nil {
			t.Fatal(err)
		}
		otherPublic, otherKey, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		otherSPKI, err := x509.MarshalPKIXPublicKey(otherPublic)
		if err != nil {
			t.Fatal(err)
		}
		other, _, err := store.RedeemNodeJoinTokenWithCertificate(ctx, state.RedeemNodeJoinTokenRequest{
			TokenDigest: otherDigest, PublicKeyDigest: sha256.Sum256(otherSPKI), IdempotencyKey: "join-other",
		}, func(node state.Node) ([]byte, error) { return issuer.Issue(node.ID, otherPublic) })
		if err != nil {
			t.Fatal(err)
		}
		neighbor := session(t, identityOf(other.CertificateDER, otherKey))
		beat(neighbor)

		previous := session(t, identityOf(enrollment.CertificateDER, key))
		beat(previous)
		// The second round shows that the end of a replaced session does not release its successor.
		for range 2 {
			next := session(t, identityOf(enrollment.CertificateDER, key))
			beat(next)
			if _, err := previous.Recv(); status.Code(err) != codes.Aborted {
				t.Fatalf("previous session was not ended as replaced: %v", err)
			}
			beat(next)
			previous = next
		}
		beat(neighbor)
	})
	t.Run("session for an unknown node", func(t *testing.T) {
		stream := session(t, identityOf(issue(t, issuer, "node_unknown", public), key))
		_ = stream.Send(heartbeat)
		if _, err := stream.Recv(); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("session for an unknown node was not rejected as unauthenticated: %v", err)
		}
	})
	t.Run("provisioned identity", func(t *testing.T) {
		response, err := handshake(t, identityOf(enrollment.CertificateDER, key))
		if err != nil {
			t.Fatalf("enrolled node could not complete the handshake: %v", err)
		}
		if response.GetNodeId() != node.ID || response.GetClusterId() != declaration.ClusterID || response.GetLocation() != "room-a" {
			t.Fatalf("handshake did not return the recorded assignment: %v", response)
		}
	})
	t.Run("missing certificate", func(t *testing.T) {
		if response, err := handshake(t); err == nil {
			t.Fatalf("handshake without a client certificate returned %v", response)
		}
	})
	t.Run("untrusted authority", func(t *testing.T) {
		otherCert, otherKey, _ := writeNodeCAFixture(t)
		other, err := identity.LoadNodeCertificateIssuer(otherCert, otherKey)
		if err != nil {
			t.Fatal(err)
		}
		if response, err := handshake(t, identityOf(issue(t, other, node.ID, public), key)); err == nil {
			t.Fatalf("certificate from another authority returned %v", response)
		}
	})
	t.Run("unknown node", func(t *testing.T) {
		_, err := handshake(t, identityOf(issue(t, issuer, "node_unknown", public), key))
		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("trusted certificate for an unknown node was not rejected as unauthenticated: %v", err)
		}
	})
	t.Run("mismatched key", func(t *testing.T) {
		otherPublic, otherKey, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		_, err = handshake(t, identityOf(issue(t, issuer, node.ID, otherPublic), otherKey))
		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("trusted certificate with another key was not rejected as unauthenticated: %v", err)
		}
	})
}
