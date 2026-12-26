package servercmd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/cli"
	"github.com/daropotter/chmura/internal/identity"
	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
)

// A deploy waits for its node without a sign of why. The status tells whether the
// server hears from that node.
func TestStatusShowsTheLastContactWithTheNode(t *testing.T) {
	fixture, runtime := enrollAgent(t), newNodeRuntime(t)
	fixture.stopServer()
	awaitExit(t, fixture.serverDone, 130, 5*time.Second, "first server")
	config, target := writeAgentDeployConfig(t, fixture, runtime, fixture.nodeID)
	other := joinSecondNode(t, fixture)
	endpoint, agentAddress, stopServer, serverDone := runAgentListenerServer(t, append(slices.Clone(fixture.serveArgs), "--deploy-config", config))
	app := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(app.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	awaitStatus := func(current, earlier string) {
		t.Helper()
		currentPattern, earlierPattern := regexp.MustCompile(current), regexp.MustCompile(earlier)
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(50 * time.Millisecond) {
			var out, diagnostics bytes.Buffer
			if code := cli.ExecuteContext(ctx, []string{"status", target, "--endpoint", endpoint, "--ca-cert", fixture.serverCert}, &out, &diagnostics); code != cli.ExitOK {
				t.Fatalf("status exited %d: %s", code, diagnostics.String())
			}
			// Each version names its own node.
			currentBlock, earlierBlock, _ := strings.Cut(out.String(), "Earlier version")
			if currentPattern.MatchString(currentBlock) && earlierPattern.MatchString(earlierBlock) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("status does not show %q and %q: %s", current, earlier, out.String())
			}
		}
	}
	deploy := func(version string) <-chan int {
		manifest := writeTestFile(t, "chmura.yaml", fmt.Sprintf("version: 1\nname: shop\napplications:\n  web:\n    source: {image: ghcr.io/acme/web@sha256:%s}\n    ports:\n      web: {number: %d, protocol: tcp}\n    health:\n      check:\n        tcp: {port: web}\n",
			strings.Repeat(version, 64), app.Listener.Addr().(*net.TCPAddr).Port))
		done := make(chan int, 1)
		go func() {
			done <- cli.ExecuteContext(ctx, []string{"deploy", target, "--endpoint", endpoint, "--ca-cert", fixture.serverCert, "--file", manifest}, io.Discard, io.Discard)
		}()
		return done
	}

	node := "Node: " + fixture.nodeID
	first := deploy("a")
	awaitStatus(node+", no contact since the server started", "")
	agent := append(executorArgs(agentAddress, fixture, runtime), fastReconnect...)
	_, stop, stopped := startAgentConnect(t, agent...)
	awaitExit(t, first, cli.ExitOK, 15*time.Second, "deploy")
	// Heartbeats count as contact, so the time does not grow with the session.
	time.Sleep(2500 * time.Millisecond)
	awaitStatus(node+", last contact [01]s ago", "")
	stop()
	awaitExit(t, stopped, 130, 5*time.Second, "agent")
	second := deploy("b")
	awaitStatus(node+", last contact [2-9]s ago", node+", last contact [2-9]s ago")

	// The next update goes to another node, which is away.
	stopServer()
	awaitExit(t, serverDone, 130, 5*time.Second, "second server")
	<-second
	content, err := os.ReadFile(config)
	if err != nil {
		t.Fatal(err)
	}
	moved := writeTestFile(t, "moved.json", strings.Replace(string(content), fixture.nodeID, other, 1))
	endpoint, agentAddress, stopServer, serverDone = runAgentListenerServer(t, append(slices.Clone(fixture.serveArgs), "--deploy-config", moved))
	deploy("c")
	startAgentConnect(t, append(executorArgs(agentAddress, fixture, runtime), fastReconnect...)...)
	awaitStatus("Node: "+other+", no contact since the server started", node+", last contact [01]s ago")

	// Without a deploy worker nobody gives the next deploy to a node.
	stopServer()
	awaitExit(t, serverDone, 130, 5*time.Second, "third server")
	endpoint, _, _, _ = runAgentListenerServer(t, fixture.serveArgs)
	deploy("d")
	awaitStatus(`"pending".*\nRevision.*\nOperation.*\nProcess: unobserved\n$`, node+", no contact since the server started")
}

// joinSecondNode enrolls another node of the same cluster, which has no agent.
func joinSecondNode(t *testing.T, fixture enrolledAgentFixture) string {
	t.Helper()
	ctx := context.Background()
	store, err := sqlite.Open(ctx, fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	_, digest := identity.GenerateNodeJoinToken()
	if _, _, err := store.IssueNodeJoinToken(ctx, state.IssueNodeJoinTokenRequest{ClusterID: fixture.declaration.ClusterID, Location: "room-a",
		TokenDigest: digest, IdempotencyKey: "second-token", ExpiresAt: time.Now().Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	enrollment, _, err := store.RedeemNodeJoinTokenWithCertificate(ctx, state.RedeemNodeJoinTokenRequest{TokenDigest: digest,
		PublicKeyDigest: sha256.Sum256([]byte("second")), IdempotencyKey: "second-join"}, func(state.Node) ([]byte, error) { return []byte("unused"), nil })
	if err != nil {
		t.Fatal(err)
	}
	return enrollment.Node.ID
}
