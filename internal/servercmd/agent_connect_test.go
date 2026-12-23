package servercmd

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/agentcmd"
	"github.com/daropotter/chmura/internal/state"
)

// enrolledAgentFixture is a running server with an agent listener and a node
// that joined it through chmura-agent join.
type enrolledAgentFixture struct {
	serverCert, agentAddress, identityDir, nodeID string
	declaration                                   state.ClusterDeclaration
	stopServer                                    context.CancelFunc
	serverDone                                    <-chan int
}

func enrollAgent(t *testing.T) enrolledAgentFixture {
	t.Helper()
	statePath, token, declaration := prepareNodeJoin(t)
	caCert, caKey, _ := writeNodeCAFixture(t)
	cert, key, _ := commandTLSFixture(t)
	endpoint, agentAddress, stop, done := runAgentListenerServer(t, append(stateServeArgs(cert, key, statePath),
		"--node-ca-cert", caCert, "--node-ca-key", caKey, "--agent-listen", "127.0.0.1:0"))
	dir := t.TempDir()
	tokenPath, identityDir := filepath.Join(dir, "token"), filepath.Join(dir, "identity")
	if err := os.WriteFile(tokenPath, []byte(token+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var out, diagnostics bytes.Buffer
	if code := agentcmd.Execute(context.Background(), []string{"join", "--url", endpoint, "--ca-cert", cert,
		"--token-file", tokenPath, "--identity-dir", identityDir}, &out, &diagnostics); code != 0 {
		t.Fatalf("chmura-agent join exited %d: %s", code, diagnostics.String())
	}
	if err := os.Remove(tokenPath); err != nil {
		t.Fatal(err)
	}
	return enrolledAgentFixture{serverCert: cert, agentAddress: agentAddress, identityDir: identityDir,
		nodeID: strings.TrimSpace(out.String()), declaration: declaration, stopServer: stop, serverDone: done}
}

// startAgentConnect runs chmura-agent connect as a fresh process would and
// returns its first output line once the node reports that it is connected.
func startAgentConnect(t *testing.T, args ...string) (string, context.CancelFunc, <-chan int) {
	t.Helper()
	reader, writer := io.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	var diagnostics bytes.Buffer
	var mu sync.Mutex
	done := make(chan int, 1)
	go func() {
		defer writer.Close()
		done <- agentcmd.Execute(ctx, append([]string{"connect"}, args...), writer, lockedWriter{&mu, &diagnostics})
	}()
	t.Cleanup(func() {
		cancel()
		_ = reader.Close()
	})
	lines := make(chan string, 1)
	go func() {
		buffered := bufio.NewReader(reader)
		line, _ := buffered.ReadString('\n')
		lines <- line
		_, _ = io.Copy(io.Discard, buffered)
	}()
	select {
	case line := <-lines:
		if line == "" {
			mu.Lock()
			defer mu.Unlock()
			t.Fatalf("connect stopped before reporting a connection: %s", diagnostics.String())
		}
		return line, cancel, done
	case <-time.After(10 * time.Second):
		t.Fatal("connect did not report a connection")
	}
	return "", nil, nil
}

type lockedWriter struct {
	mu     *sync.Mutex
	writer io.Writer
}

func (w lockedWriter) Write(data []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.writer.Write(data)
}

func awaitExit(t *testing.T, done <-chan int, want int, within time.Duration, what string) {
	t.Helper()
	select {
	case code := <-done:
		if code != want {
			t.Fatalf("%s exited %d, want %d", what, code, want)
		}
	case <-time.After(within):
		t.Fatalf("%s did not exit within %s", what, within)
	}
}

func TestAgentConnectsWithItsEnrolledIdentityAfterARestart(t *testing.T) {
	fixture := enrollAgent(t)
	agent := func(want int, args ...string) {
		t.Helper()
		var out, diagnostics bytes.Buffer
		if code := agentcmd.Execute(context.Background(), args, &out, &diagnostics); code != want {
			t.Fatalf("chmura-agent %s exited %d, want %d: %s", args[0], code, want, diagnostics.String())
		}
	}
	unenrolled := filepath.Join(t.TempDir(), "unenrolled")
	agent(2, "connect", "--address", fixture.agentAddress, "--ca-cert", fixture.serverCert, "--identity-dir", unenrolled)
	if _, err := os.Stat(unenrolled); !os.IsNotExist(err) {
		t.Fatal("connect created an identity directory for a node that never joined")
	}

	output, stop, done := startAgentConnect(t, "--address", fixture.agentAddress, "--ca-cert", fixture.serverCert, "--identity-dir", fixture.identityDir)
	if fixture.nodeID == "" || !strings.Contains(output, fixture.nodeID) || !strings.Contains(output, fixture.declaration.ClusterID) || !strings.Contains(output, "room-a") {
		t.Fatalf("connect did not report the node's assignment: %q", output)
	}
	stop()
	awaitExit(t, done, 130, 5*time.Second, "canceled agent")
	// Without explicit trust the server's private certificate must not be accepted.
	agent(1, "connect", "--address", fixture.agentAddress, "--identity-dir", fixture.identityDir)
}

func TestAgentSessionStaysUpUntilTheConnectionIsLost(t *testing.T) {
	fixture := enrollAgent(t)
	proxyAddress, stall := stallingProxy(t, fixture.agentAddress)
	_, _, done := startAgentConnect(t, "--address", proxyAddress, "--ca-cert", fixture.serverCert,
		"--identity-dir", fixture.identityDir, "--heartbeat-interval", "100ms")
	// The agent gives up after three unanswered intervals, so surviving ten proves that heartbeats are acknowledged.
	select {
	case code := <-done:
		t.Fatalf("agent session ended with code %d while the connection was healthy", code)
	case <-time.After(time.Second):
	}
	// The connection stays open but carries nothing: only missing acknowledgments can reveal the loss.
	stall()
	awaitExit(t, done, 1, 5*time.Second, "agent on a silent connection")
}

func TestAgentSessionEndsWhenTheServerStops(t *testing.T) {
	fixture := enrollAgent(t)
	_, _, done := startAgentConnect(t, "--address", fixture.agentAddress, "--ca-cert", fixture.serverCert, "--identity-dir", fixture.identityDir)
	fixture.stopServer()
	// An open session must not hold the server for its whole shutdown grace period.
	awaitExit(t, fixture.serverDone, 130, 3*time.Second, "server with an open agent session")
	awaitExit(t, done, 1, 5*time.Second, "agent after the server stopped")
}

// stallingProxy forwards TCP to target until stall is called. After that it
// keeps every connection open and forwards nothing in either direction.
func stallingProxy(t *testing.T, target string) (string, func()) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var stalled atomic.Bool
	closed := make(chan struct{})
	t.Cleanup(func() {
		close(closed)
		listener.Close()
	})
	forward := func(from, to net.Conn) {
		buffer := make([]byte, 32<<10)
		for {
			n, err := from.Read(buffer)
			if stalled.Load() {
				<-closed
				return
			}
			if n > 0 {
				if _, err := to.Write(buffer[:n]); err != nil {
					return
				}
			}
			if err != nil {
				to.Close()
				return
			}
		}
	}
	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			server, err := net.Dial("tcp", target)
			if err != nil {
				client.Close()
				continue
			}
			go func() {
				<-closed
				client.Close()
				server.Close()
			}()
			go forward(client, server)
			go forward(server, client)
		}
	}()
	return listener.Addr().String(), func() { stalled.Store(true) }
}
