package servercmd

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/daropotter/chmura/internal/api/agentv1"
)

func TestServeAcceptsEnrolledAgentsOnTheAgentListener(t *testing.T) {
	statePath, token, declaration := prepareNodeJoin(t)
	caCert, caKey, _ := writeNodeCAFixture(t)
	cert, key, client := commandTLSFixture(t)
	args := append(stateServeArgs(cert, key, statePath), "--node-ca-cert", caCert, "--node-ca-key", caKey, "--agent-listen", "127.0.0.1:0")

	endpoint, agentAddress, cancel, done := runAgentListenerServer(t, args)

	_, nodeKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	csr, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{}, nodeKey)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(map[string]any{"csr": csr, "require-certificate": true})
	if err != nil {
		t.Fatal(err)
	}
	_, data := postDeployment(t, client, endpoint+"/v1/nodes/join", "Bearer "+token, "join", "application/json", body, http.StatusCreated)
	var receipt struct {
		ID          string `json:"node-id"`
		Certificate []byte `json:"client-certificate"`
	}
	if err := json.Unmarshal(data, &receipt); err != nil || receipt.ID == "" || len(receipt.Certificate) == 0 {
		t.Fatal("join returned no client identity or certificate")
	}

	roots := client.Transport.(*http.Transport).TLSClientConfig.RootCAs
	handshake := func(certificates ...tls.Certificate) (*agentv1.HandshakeResponse, error) {
		connection, err := grpc.NewClient(agentAddress, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
			RootCAs: roots, Certificates: certificates, MinVersion: tls.VersionTLS13,
		})))
		if err != nil {
			t.Fatal(err)
		}
		defer connection.Close()
		call, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		return agentv1.NewAgentServiceClient(connection).Handshake(call, &agentv1.HandshakeRequest{AgentVersion: "test"})
	}
	response, err := handshake(tls.Certificate{Certificate: [][]byte{receipt.Certificate}, PrivateKey: nodeKey})
	if err != nil {
		t.Fatalf("enrolled node could not complete the handshake: %v", err)
	}
	if response.GetNodeId() != receipt.ID || response.GetClusterId() != declaration.ClusterID || response.GetLocation() != "room-a" {
		t.Fatalf("handshake did not return the recorded assignment: %v", response)
	}
	if response, err := handshake(); err == nil {
		t.Fatalf("agent listener answered a client without a certificate: %v", response)
	}

	// An open agent connection must not hold the server past cancellation.
	idle, err := grpc.NewClient(agentAddress, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
		RootCAs: roots, MinVersion: tls.VersionTLS13,
		Certificates: []tls.Certificate{{Certificate: [][]byte{receipt.Certificate}, PrivateKey: nodeKey}},
	})))
	if err != nil {
		t.Fatal(err)
	}
	defer idle.Close()
	if _, err := agentv1.NewAgentServiceClient(idle).Handshake(context.Background(), &agentv1.HandshakeRequest{}); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case code := <-done:
		if code != 130 {
			t.Fatalf("canceled server exited %d, want 130", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("server did not stop after cancellation")
	}
	if connection, err := net.DialTimeout("tcp", agentAddress, time.Second); err == nil {
		connection.Close()
		t.Fatal("agent listener still accepts connections after shutdown")
	}
}

func TestServeRejectsAnAgentListenerWithoutANodeCA(t *testing.T) {
	cert, key, _ := commandTLSFixture(t)
	args := append(stateServeArgs(cert, key, filepath.Join(t.TempDir(), "state.db")), "--agent-listen", "127.0.0.1:0")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if code := Execute(ctx, args, io.Discard, io.Discard); code != 2 {
		t.Fatalf("agent listener without a node CA exited %d, want 2", code)
	}
}

// runAgentListenerServer starts serve and returns the announced HTTPS endpoint
// and agent address. It drains further output so the server never blocks.
func runAgentListenerServer(t *testing.T, args []string) (string, string, context.CancelFunc, <-chan int) {
	t.Helper()
	return runAgentListenerServerWith(t, io.Discard, args)
}

// runAgentListenerServerWith is runAgentListenerServer for tests that read diagnostics.
func runAgentListenerServerWith(t *testing.T, diagnostics io.Writer, args []string) (string, string, context.CancelFunc, <-chan int) {
	t.Helper()
	reader, writer := io.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	go func() {
		defer writer.Close()
		done <- Execute(ctx, args, writer, diagnostics)
	}()
	t.Cleanup(func() {
		cancel()
		_ = reader.Close()
	})
	words := make(chan string)
	go func() {
		defer close(words)
		scanner := bufio.NewScanner(reader)
		for scanner.Scan() {
			for _, word := range strings.Fields(scanner.Text()) {
				words <- word
			}
		}
	}()
	var endpoint, agentAddress string
	timeout := time.After(5 * time.Second)
	for endpoint == "" || agentAddress == "" {
		select {
		case word, ok := <-words:
			if !ok {
				t.Fatal("server stopped before announcing both listeners")
			}
			if strings.HasPrefix(word, "https://") {
				endpoint = word
			} else if _, _, err := net.SplitHostPort(word); err == nil {
				agentAddress = word
			}
		case <-timeout:
			t.Fatal("server did not announce the API and agent listeners")
		}
	}
	go func() {
		for range words {
		}
	}()
	return endpoint, agentAddress, cancel, done
}
