package agentv1_test

import (
	"context"
	"net"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/daropotter/chmura/internal/api/agentv1"
)

type assignment struct {
	agentv1.UnimplementedAgentServiceServer
	seen chan string
}

func (a assignment) Handshake(_ context.Context, request *agentv1.HandshakeRequest) (*agentv1.HandshakeResponse, error) {
	a.seen <- request.GetAgentVersion()
	return &agentv1.HandshakeResponse{NodeId: "node_fixture", ClusterId: "cl_fixture", Location: "room-a"}, nil
}

func dial(t *testing.T, service agentv1.AgentServiceServer) agentv1.AgentServiceClient {
	t.Helper()
	listener := bufconn.Listen(1 << 16)
	server := grpc.NewServer()
	agentv1.RegisterAgentServiceServer(server, service)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	connection, err := grpc.NewClient("passthrough:///agent", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { connection.Close() })
	return agentv1.NewAgentServiceClient(connection)
}

func TestHandshakeCarriesTheServerDerivedAssignment(t *testing.T) {
	service := assignment{seen: make(chan string, 1)}
	response, err := dial(t, service).Handshake(context.Background(), &agentv1.HandshakeRequest{AgentVersion: "1.2.3"})
	if err != nil {
		t.Fatal(err)
	}
	if version := <-service.seen; version != "1.2.3" {
		t.Fatalf("server received agent version %q", version)
	}
	if response.GetNodeId() != "node_fixture" || response.GetClusterId() != "cl_fixture" || response.GetLocation() != "room-a" {
		t.Fatalf("handshake did not return the assignment: %v", response)
	}
}

func TestHandshakeIsUnimplementedUntilAServerProvidesIt(t *testing.T) {
	_, err := dial(t, agentv1.UnimplementedAgentServiceServer{}).Handshake(context.Background(), &agentv1.HandshakeRequest{})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("placeholder server answered the handshake: %v", err)
	}
}
