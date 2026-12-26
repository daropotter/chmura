package servercmd

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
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
	serverCert, agentAddress, identityDir, nodeID, statePath string
	serveArgs                                                []string
	declaration                                              state.ClusterDeclaration
	stopServer                                               context.CancelFunc
	serverDone                                               <-chan int
}

func enrollAgent(t *testing.T) enrolledAgentFixture {
	t.Helper()
	statePath, token, declaration := prepareNodeJoin(t)
	caCert, caKey, _ := writeNodeCAFixture(t)
	cert, key, _ := commandTLSFixture(t)
	serveArgs := append(stateServeArgs(cert, key, statePath),
		"--node-ca-cert", caCert, "--node-ca-key", caKey, "--agent-listen", "127.0.0.1:0")
	endpoint, agentAddress, stop, done := runAgentListenerServer(t, serveArgs)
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
	return enrolledAgentFixture{statePath: statePath, serveArgs: serveArgs, serverCert: cert, agentAddress: agentAddress, identityDir: identityDir,
		nodeID: strings.TrimSpace(out.String()), declaration: declaration, stopServer: stop, serverDone: done}
}

// startAgentConnect runs chmura-agent connect as a fresh process would and
// returns its first output line once the node reports that it is connected.
func startAgentConnect(t *testing.T, args ...string) (string, context.CancelFunc, <-chan int) {
	t.Helper()
	lines, cancel, done := startAgentConnectLines(t, args...)
	return awaitConnected(t, lines), cancel, done
}

// startAgentConnectLines is startAgentConnect for tests that follow every
// connection the agent reports. The channel closes when the agent exits.
func startAgentConnectLines(t *testing.T, args ...string) (<-chan string, context.CancelFunc, <-chan int) {
	t.Helper()
	return startAgentConnectWith(t, io.Discard, args...)
}

// startAgentConnectWith is startAgentConnectLines for tests that read diagnostics.
func startAgentConnectWith(t *testing.T, diagnostics io.Writer, args ...string) (<-chan string, context.CancelFunc, <-chan int) {
	t.Helper()
	reader, writer := io.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	go func() {
		defer writer.Close()
		done <- agentcmd.Execute(ctx, append([]string{"connect"}, args...), writer, diagnostics)
	}()
	t.Cleanup(func() {
		cancel()
		_ = reader.Close()
	})
	lines := make(chan string, 64)
	go func() {
		defer close(lines)
		scanner := bufio.NewScanner(reader)
		for scanner.Scan() {
			select {
			case lines <- scanner.Text():
			default:
			}
		}
	}()
	return lines, cancel, done
}

func awaitConnected(t *testing.T, lines <-chan string) string {
	t.Helper()
	select {
	case line, ok := <-lines:
		if !ok {
			t.Fatal("agent stopped before reporting a connection")
		}
		return line
	case <-time.After(10 * time.Second):
		t.Fatal("agent did not report a connection")
	}
	return ""
}

func stillRunning(t *testing.T, done <-chan int, during time.Duration, what string) {
	t.Helper()
	select {
	case code := <-done:
		t.Fatalf("%s exited with code %d", what, code)
	case <-time.After(during):
	}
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

var fastReconnect = []string{"--heartbeat-interval", "100ms", "--reconnect-delay", "50ms", "--reconnect-max-delay", "200ms"}

func TestAgentReconnectsAfterASilentConnection(t *testing.T) {
	fixture := enrollAgent(t)
	proxy := newFaultProxy(t, fixture.agentAddress)
	lines, stop, done := startAgentConnectLines(t, append([]string{"--address", proxy.address, "--ca-cert", fixture.serverCert,
		"--identity-dir", fixture.identityDir}, fastReconnect...)...)
	awaitConnected(t, lines)
	// The agent gives up on a session after three unanswered intervals, so surviving ten proves that heartbeats are acknowledged.
	stillRunning(t, done, time.Second, "agent on a healthy connection")
	select {
	case line := <-lines:
		t.Fatalf("agent reported another connection while the first was healthy: %q", line)
	default:
	}
	// Connections stay open but carry nothing: only missing acknowledgments can reveal the loss.
	proxy.mode.Store(proxyStall)
	stillRunning(t, done, time.Second, "agent on a silent connection")
	proxy.mode.Store(proxyForward)
	awaitConnected(t, lines)
	stop()
	awaitExit(t, done, 130, 5*time.Second, "canceled agent")
}

func TestAgentReconnectsAfterRefusedConnections(t *testing.T) {
	fixture := enrollAgent(t)
	proxy := newFaultProxy(t, fixture.agentAddress)
	lines, _, done := startAgentConnectLines(t, append([]string{"--address", proxy.address, "--ca-cert", fixture.serverCert,
		"--identity-dir", fixture.identityDir}, fastReconnect...)...)
	awaitConnected(t, lines)
	proxy.cut()
	// Longer than the largest backoff, so several attempts fail before the path returns.
	stillRunning(t, done, time.Second, "agent while the installation is unreachable")
	proxy.mode.Store(proxyForward)
	awaitConnected(t, lines)
	stillRunning(t, done, 500*time.Millisecond, "reconnected agent")
}

func TestAgentStopsWhenItsIdentityIsRejectedOnReconnect(t *testing.T) {
	fixture := enrollAgent(t)
	proxy := newFaultProxy(t, fixture.agentAddress)
	lines, _, done := startAgentConnectLines(t, append([]string{"--address", proxy.address, "--ca-cert", fixture.serverCert,
		"--identity-dir", fixture.identityDir}, fastReconnect...)...)
	awaitConnected(t, lines)
	db, err := sql.Open("sqlite", fixture.statePath+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("DELETE FROM nodes"); err != nil {
		t.Fatal(err)
	}
	proxy.cut()
	proxy.mode.Store(proxyForward)
	// Retrying cannot fix a rejected identity, so the agent must report it and stop.
	awaitExit(t, done, 1, 5*time.Second, "agent with a rejected identity")
}

func TestAgentStopsWhenAnotherProcessTakesOverItsIdentity(t *testing.T) {
	fixture := enrollAgent(t)
	args := append([]string{"--address", fixture.agentAddress, "--ca-cert", fixture.serverCert,
		"--identity-dir", fixture.identityDir}, fastReconnect...)
	_, _, first := startAgentConnect(t, args...)
	_, stop, second := startAgentConnect(t, args...)
	// Retrying would take the identity back, and the two processes would replace each other forever.
	awaitExit(t, first, 3, 5*time.Second, "replaced agent")
	stillRunning(t, second, time.Second, "agent that took over")
	stop()
	awaitExit(t, second, 130, 5*time.Second, "canceled agent")
}

func TestAgentKeepsRetryingAfterTheServerStops(t *testing.T) {
	fixture := enrollAgent(t)
	_, stop, done := startAgentConnect(t, append([]string{"--address", fixture.agentAddress, "--ca-cert", fixture.serverCert,
		"--identity-dir", fixture.identityDir}, fastReconnect...)...)
	fixture.stopServer()
	// An open session must not hold the server for its whole shutdown grace period.
	awaitExit(t, fixture.serverDone, 130, 3*time.Second, "server with an open agent session")
	stillRunning(t, done, time.Second, "agent after the server stopped")
	stop()
	awaitExit(t, done, 130, 5*time.Second, "canceled agent")
}

const (
	proxyForward int32 = iota
	proxyStall
	proxyRefuse
)

// faultProxy forwards TCP to a target and can simulate two failures: a path
// that stays open but delivers nothing until it recovers (stall), and one that
// drops and refuses connections (cut).
type faultProxy struct {
	address string
	mode    atomic.Int32
	mu      sync.Mutex
	open    []net.Conn
}

func (p *faultProxy) cut() {
	p.mode.Store(proxyRefuse)
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, connection := range p.open {
		connection.Close()
	}
	p.open = nil
}

func newFaultProxy(t *testing.T, target string) *faultProxy {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	proxy := &faultProxy{address: listener.Addr().String()}
	closed := make(chan struct{})
	t.Cleanup(func() {
		close(closed)
		listener.Close()
		proxy.cut()
	})
	forward := func(from, to net.Conn) {
		buffer := make([]byte, 32<<10)
		for {
			n, err := from.Read(buffer)
			// A stalled path holds the data and delivers it once the path recovers.
			for proxy.mode.Load() == proxyStall {
				select {
				case <-closed:
					return
				case <-time.After(10 * time.Millisecond):
				}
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
			if proxy.mode.Load() == proxyRefuse {
				client.Close()
				continue
			}
			server, err := net.Dial("tcp", target)
			if err != nil {
				client.Close()
				continue
			}
			proxy.mu.Lock()
			proxy.open = append(proxy.open, client, server)
			proxy.mu.Unlock()
			go forward(client, server)
			go forward(server, client)
		}
	}()
	return proxy
}

// syncBuffer collects output that a test reads while the command still runs.
type syncBuffer struct {
	mu   sync.Mutex
	text strings.Builder
}

func (b *syncBuffer) Write(data []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.text.Write(data)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.text.String()
}
