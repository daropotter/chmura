package servercmd

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/cli"
	"github.com/daropotter/chmura/internal/identity"
	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
)

// writeAgentDeployConfig registers a project and an administrator, and writes a
// deploy configuration that gives the project's work to nodeID.
func writeAgentDeployConfig(t *testing.T, fixture enrolledAgentFixture, runtime *nodeRuntime, nodeID string) (string, string) {
	t.Helper()
	ctx := context.Background()
	store, err := sqlite.Open(ctx, fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	token := strings.Repeat("a", 64)
	t.Setenv("CHMURA_TOKEN", token)
	digest, err := identity.AdminTokenDigest([]byte(token))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.BootstrapAdmin(ctx, state.BootstrapAdminRequest{Name: "test-admin", TokenDigest: digest, IdempotencyKey: "admin"}); err != nil {
		t.Fatal(err)
	}
	space, _, err := store.CreateSpace(ctx, state.CreateSpaceRequest{Name: "production", ClusterID: fixture.declaration.ClusterID, IdempotencyKey: "space"})
	if err != nil {
		t.Fatal(err)
	}
	project, _, err := store.CreateProject(ctx, state.CreateProjectRequest{Name: "shop", SpaceID: space.ID, IdempotencyKey: "project"})
	if err != nil {
		t.Fatal(err)
	}
	config := filepath.Join(t.TempDir(), "deploy.json")
	content := fmt.Sprintf(`{"space-id":%q,"project-id":%q,"kubeconfig":%q,"namespace":"shop-runtime","node":"node-a","cpu-milli":100,"memory-bytes":67108864,"agent-node-id":%q}`,
		space.ID, project.ID, runtime.kubeconfig, nodeID)
	if err := os.WriteFile(config, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return config, space.ID + "/" + project.ID
}

func TestDeployRunsOnTheConfiguredAgentNode(t *testing.T) {
	fixture, runtime := enrollAgent(t), newNodeRuntime(t)
	fixture.stopServer()
	awaitExit(t, fixture.serverDone, 130, 5*time.Second, "first server")
	config, target := writeAgentDeployConfig(t, fixture, runtime, fixture.nodeID)
	endpoint, agentAddress, _, _ := runAgentListenerServer(t, append(slices.Clone(fixture.serveArgs), "--deploy-config", config))

	app := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(app.Close)
	manifest := filepath.Join(t.TempDir(), "chmura.yaml")
	content := fmt.Sprintf("version: 1\nname: shop\napplications:\n  web:\n    source: {image: ghcr.io/acme/web@sha256:%s}\n    ports:\n      web: {number: %d, protocol: tcp}\n    health:\n      check:\n        tcp: {port: web}\n",
		strings.Repeat("a", 64), app.Listener.Addr().(*net.TCPAddr).Port)
	if err := os.WriteFile(manifest, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	var out, diagnostics bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	deployed := make(chan int, 1)
	go func() {
		deployed <- cli.ExecuteContext(ctx, []string{"deploy", target, "--endpoint", endpoint, "--ca-cert", fixture.serverCert, "--file", manifest}, &out, &diagnostics)
	}()
	// Without its agent the work waits: the server must not run it itself.
	stillRunning(t, deployed, 2500*time.Millisecond, "deploy without an agent")
	if creates := runtime.creates.Load(); creates != 0 {
		t.Fatalf("the server created %d instances of an agent's work", creates)
	}
	startAgentConnect(t, executorArgs(agentAddress, fixture, runtime)...)
	awaitExit(t, deployed, cli.ExitOK, 15*time.Second, "deploy")
	if creates := runtime.creates.Load(); creates != 1 {
		t.Fatalf("the deploy created %d instances, want 1", creates)
	}
}

func TestServeRejectsAnUnusableAgentNode(t *testing.T) {
	fixture, runtime := enrollAgent(t), newNodeRuntime(t)
	fixture.stopServer()
	awaitExit(t, fixture.serverDone, 130, 5*time.Second, "first server")
	config, _ := writeAgentDeployConfig(t, fixture, runtime, "node_unknown")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var diagnostics bytes.Buffer
	if code := Execute(ctx, append(slices.Clone(fixture.serveArgs), "--deploy-config", config), io.Discard, &diagnostics); code != 2 || !strings.Contains(diagnostics.String(), "agent-node-id") {
		t.Fatalf("unknown agent node exited %d, want 2: %s", code, diagnostics.String())
	}
	diagnostics.Reset()
	withoutChannel := append(slices.Clone(fixture.serveArgs[:len(fixture.serveArgs)-2]), "--deploy-config", config)
	if code := Execute(ctx, withoutChannel, io.Discard, &diagnostics); code != 2 || !strings.Contains(diagnostics.String(), "--agent-listen") {
		t.Fatalf("agent node without an agent channel exited %d, want 2: %s", code, diagnostics.String())
	}
}
