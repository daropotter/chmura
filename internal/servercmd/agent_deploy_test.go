package servercmd

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/daropotter/chmura/internal/cli"
	"github.com/daropotter/chmura/internal/engine/k3s"
	"github.com/daropotter/chmura/internal/identity"
	"github.com/daropotter/chmura/internal/server"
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

func TestDeployUpdatesARunningApplication(t *testing.T) {
	fixture, runtime := enrollAgent(t), newNodeRuntime(t)
	fixture.stopServer()
	awaitExit(t, fixture.serverDone, 130, 5*time.Second, "first server")
	serverConfig, target := writeAgentDeployConfig(t, fixture, runtime, "")
	content, err := os.ReadFile(serverConfig)
	if err != nil {
		t.Fatal(err)
	}
	agentConfig := writeTestFile(t, "agent.json", strings.Replace(string(content), `"agent-node-id":""`, fmt.Sprintf(`"agent-node-id":%q`, fixture.nodeID), 1))
	app := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(app.Close)
	port := app.Listener.Addr().(*net.TCPAddr).Port
	image := func(version string) string { return "ghcr.io/acme/web@sha256:" + strings.Repeat(version, 64) }
	deploy := func(endpoint, version string, want int) string {
		t.Helper()
		manifest := writeTestFile(t, "chmura.yaml", fmt.Sprintf("version: 1\nname: shop\napplications:\n  web:\n    source: {image: %s}\n    ports:\n      web: {number: %d, protocol: tcp}\n    health:\n      check:\n        tcp: {port: web}\n",
			image(version), port))
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		var out, diagnostics bytes.Buffer
		if code := cli.ExecuteContext(ctx, []string{"deploy", target, "--endpoint", endpoint, "--ca-cert", fixture.serverCert, "--file", manifest}, &out, &diagnostics); code != want {
			t.Fatalf("deploy of version %s exited %d, want %d: %s", version, code, want, diagnostics.String())
		}
		return diagnostics.String()
	}
	// expect waits until exactly these versions have an instance.
	expect := func(versions ...string) {
		t.Helper()
		var wanted []string
		for _, version := range versions {
			wanted = append(wanted, image(version))
		}
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
			got := runtime.images()
			if slices.Equal(got, wanted) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("instances run %v, want %v", got, wanted)
			}
		}
	}

	// The first version was deployed before the project had an agent.
	endpoint, _, stop, done := runAgentListenerServer(t, append(slices.Clone(fixture.serveArgs), "--deploy-config", serverConfig))
	deploy(endpoint, "a", cli.ExitOK)
	expect("a")
	if diagnostics := deploy(endpoint, "b", cli.ExitError); !strings.Contains(diagnostics, "agent-node-required") {
		t.Fatalf("an update without an agent node does not say what is missing: %s", diagnostics)
	}
	expect("a")
	stop()
	awaitExit(t, done, 130, 5*time.Second, "server without an agent node")

	endpoint, agentAddress, _, _ := runAgentListenerServer(t, append(slices.Clone(fixture.serveArgs), "--deploy-config", agentConfig))
	startAgentConnect(t, executorArgs(agentAddress, fixture, runtime)...)
	var sawBoth atomic.Bool
	runtime.onCreate = func() { sawBoth.Store(runtime.count() == 2) }
	deploy(endpoint, "b", cli.ExitOK)
	expect("b")
	if !sawBoth.Load() {
		t.Fatal("the first version stopped before the second started")
	}

	// A failed update leaves the serving version alone, and the failed one readable.
	runtime.exits.Store(true)
	deploy(endpoint, "c", cli.ExitError)
	time.Sleep(1500 * time.Millisecond)
	expect("b", "c")
	runtime.exits.Store(false)
	deploy(endpoint, "d", cli.ExitOK)
	expect("d")
}

// interruptedStore ends a worker's pass right after one of its steps is recorded,
// as a server does that is killed there.
type interruptedStore struct {
	server.DeployWorkerStore
	after string
}

var errInterrupted = errors.New("the server was killed")

func (s interruptedStore) StartDeploy(ctx context.Context, start state.DeployStart) (state.Operation, bool, error) {
	operation, started, err := s.DeployWorkerStore.StartDeploy(ctx, start)
	if err == nil && s.after == "start" {
		err = errInterrupted
	}
	return operation, started, err
}

func (s interruptedStore) AdmitDeployGeneration(ctx context.Context, request state.DeployGenerationRequest) (state.Generation, bool, error) {
	generation, admitted, err := s.DeployWorkerStore.AdmitDeployGeneration(ctx, request)
	if err == nil && s.after == "admission" {
		err = errInterrupted
	}
	return generation, admitted, err
}

// A server that was killed while it gave an update to the node can come back
// without agent-node-id. The update must end all the same.
func TestInterruptedUpdateEndsWithoutAgentNode(t *testing.T) {
	for _, mode := range []struct{ name, after, application string }{
		{"started", "start", "web"},
		{"started under another name", "start", "site"},
		{"admitted", "admission", "web"},
		{"admitted under another name", "admission", "site"},
	} {
		t.Run(mode.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
			defer cancel()
			fixture, runtime := enrollAgent(t), newNodeRuntime(t)
			fixture.stopServer()
			awaitExit(t, fixture.serverDone, 130, 5*time.Second, "first server")
			agentConfig, target := writeAgentDeployConfig(t, fixture, runtime, fixture.nodeID)
			content, err := os.ReadFile(agentConfig)
			if err != nil {
				t.Fatal(err)
			}
			serverConfig := writeTestFile(t, "server.json", strings.Replace(string(content), fmt.Sprintf(`"agent-node-id":%q`, fixture.nodeID), `"agent-node-id":""`, 1))
			app := httptest.NewServer(http.NotFoundHandler())
			t.Cleanup(app.Close)
			image := func(version string) string { return "ghcr.io/acme/web@sha256:" + strings.Repeat(version, 64) }
			manifest := func(application, version string) string {
				return fmt.Sprintf("version: 1\nname: shop\napplications:\n  %s:\n    source: {image: %s}\n    ports:\n      web: {number: %d, protocol: tcp}\n    health:\n      check:\n        tcp: {port: web}\n",
					application, image(version), app.Listener.Addr().(*net.TCPAddr).Port)
			}
			serve := func(config string) (string, func()) {
				endpoint, address, stop, done := runAgentListenerServer(t, append(slices.Clone(fixture.serveArgs), "--deploy-config", config))
				_, stopAgent, agentDone := startAgentConnect(t, executorArgs(address, fixture, runtime)...)
				return endpoint, func() {
					stopAgent()
					awaitExit(t, agentDone, 130, 5*time.Second, "agent")
					stop()
					awaitExit(t, done, 130, 5*time.Second, "server")
				}
			}
			run := func(endpoint string, args ...string) string {
				t.Helper()
				var out, diagnostics bytes.Buffer
				if code := cli.ExecuteContext(ctx, append(args, "--endpoint", endpoint, "--ca-cert", fixture.serverCert), &out, &diagnostics); code != cli.ExitOK {
					t.Fatalf("%s exited %d: %s", args[0], code, diagnostics.String())
				}
				return out.String()
			}
			expect := func(version string) {
				t.Helper()
				for deadline := time.Now().Add(10 * time.Second); !slices.Equal(runtime.images(), []string{image(version)}); time.Sleep(20 * time.Millisecond) {
					if time.Now().After(deadline) {
						t.Fatalf("instances run %v, want only %s", runtime.images(), image(version))
					}
				}
			}

			endpoint, stop := serve(agentConfig)
			run(endpoint, "deploy", target, "--file", writeTestFile(t, "chmura.yaml", manifest("web", "a")))
			expect("a")
			stop()

			store, err := sqlite.Open(ctx, fixture.statePath)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { store.Close() })
			spaceID, projectID, _ := strings.Cut(target, "/")
			first, err := store.CurrentRevision(ctx, spaceID, projectID)
			if err != nil {
				t.Fatal(err)
			}
			update, _, err := server.SubmitDeploy(ctx, store, server.DeploySubmission{SpaceID: spaceID, ProjectID: projectID, IdempotencyKey: "update",
				ExpectedVersion: first.Version, ExpectedRevisionID: first.RevisionID, Manifest: []byte(manifest(mode.application, "b"))})
			if err != nil {
				t.Fatal(err)
			}
			worker, err := configureProjectDeploy(ctx, http.NewServeMux(), store, agentConfig, true, nil)
			if err != nil {
				t.Fatal(err)
			}
			worker.Store = interruptedStore{worker.Store, mode.after}
			if err := worker.RunOnce(ctx); !errors.Is(err, errInterrupted) {
				t.Fatalf("the update was not interrupted: %v", err)
			}

			if mode.after == "admission" {
				// The server cannot finish it, and says who can.
				alone, err := configureProjectDeploy(ctx, http.NewServeMux(), store, serverConfig, false, nil)
				if err != nil {
					t.Fatal(err)
				}
				if err := alone.RunOnce(ctx); err == nil || !strings.Contains(err.Error(), "agent") {
					t.Fatalf("an update that waits for an agent does not say so: %v", err)
				}
			}
			endpoint, stop = serve(serverConfig)
			want, left := `"succeeded"`, "b"
			if mode.after == "start" {
				want, left = "agent-node-required", "a"
			}
			for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(50 * time.Millisecond) {
				inspected := run(endpoint, "operation", "inspect", update.Operation.ID)
				if strings.Contains(inspected, want) {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("the interrupted update did not end with %s: %s", want, inspected)
				}
			}
			expect(left)
			stop()

			// With the agent node back in the configuration, updates work again.
			endpoint, _ = serve(agentConfig)
			run(endpoint, "deploy", target, "--file", writeTestFile(t, "chmura.yaml", manifest(mode.application, "c")))
			expect("c")
		})
	}
}

// A server whose configuration does not name the node of an admitted update leaves
// it to that node and says so. It finishes only a project's first deploy itself.
func TestServerLeavesAnUpdateToItsNode(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	fixture, runtime := enrollAgent(t), newNodeRuntime(t)
	fixture.stopServer()
	awaitExit(t, fixture.serverDone, 130, 5*time.Second, "first server")
	config, target := writeAgentDeployConfig(t, fixture, runtime, fixture.nodeID)
	spaceID, projectID, _ := strings.Cut(target, "/")
	store, err := sqlite.Open(ctx, fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	withNode, err := configureProjectDeploy(ctx, http.NewServeMux(), store, config, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	withoutNode, otherNode := withNode, withNode
	withoutNode.AgentNodeID, otherNode.AgentNodeID = "", "node_other"

	app := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(app.Close)
	var head state.RevisionSelection
	submit := func(application, version string) string {
		t.Helper()
		accepted, _, err := server.SubmitDeploy(ctx, store, server.DeploySubmission{SpaceID: spaceID, ProjectID: projectID, IdempotencyKey: application + version,
			ExpectedVersion: head.Version, ExpectedRevisionID: head.RevisionID,
			Manifest: []byte(fmt.Sprintf("version: 1\nname: shop\napplications:\n  %s:\n    source: {image: ghcr.io/acme/web@sha256:%s}\n    ports:\n      web: {number: %d, protocol: tcp}\n    health:\n      check:\n        tcp: {port: web}\n",
				application, strings.Repeat(version, 64), app.Listener.Addr().(*net.TCPAddr).Port))})
		if err != nil {
			t.Fatal(err)
		}
		head = accepted.Selection
		return accepted.Operation.ID
	}
	status := func(id string) state.OperationStatus {
		t.Helper()
		operation, err := store.Get(ctx, projectID, id)
		if err != nil {
			t.Fatal(err)
		}
		return operation.Status
	}
	finish := func(id string) {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); status(id) == state.OperationRunning; time.Sleep(20 * time.Millisecond) {
			if err := withoutNode.RunOnce(ctx); time.Now().After(deadline) {
				t.Fatalf("the server does not finish the deploy: %v", err)
			}
		}
		if got := status(id); got != state.OperationSucceeded {
			t.Fatalf("deploy ended as %s", got)
		}
	}
	leftToNode := func(moment, id string) {
		t.Helper()
		for _, worker := range []server.DeployWorker{withoutNode, otherNode} {
			if err := worker.RunOnce(ctx); err == nil || !strings.Contains(err.Error(), fixture.nodeID) {
				t.Fatalf("%s: a server with node %q does not name the node of the update: %v", moment, worker.AgentNodeID, err)
			}
		}
		if got := status(id); got != state.OperationRunning {
			t.Fatalf("%s: update is %s", moment, got)
		}
	}
	admit := func() {
		t.Helper()
		if err := withNode.RunOnce(ctx); err != nil {
			t.Fatal(err)
		}
	}

	// Nothing has to be retired for a first deploy, so the server takes it over.
	first := submit("web", "a")
	admit()
	finish(first)

	update := submit("web", "b")
	admit()
	leftToNode("update", update)
	serving, err := store.GetProcess(ctx, projectID, "web/0", first)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.RecordProcessTerminal(ctx, state.ProcessTerminalObservation{Scope: projectID, SlotID: "web/0", GenerationID: first, IdempotencyKey: "exit",
		Identity: serving.Identity, StartedAt: serving.StartedAt, Terminal: state.ProcessTerminal{Cause: state.ProcessExited, OccurredAt: serving.StartedAt, Evidence: []byte("{}")}}); err != nil {
		t.Fatal(err)
	}
	admit()
	if generation, err := store.CurrentGeneration(ctx, projectID, "web/0"); err != nil || generation.Version != 3 {
		t.Fatalf("the serving version was not restarted: %+v, %v", generation, err)
	}
	leftToNode("serving version restarted", update)
	renamed := submit("site", "c")
	admit()
	leftToNode("another name", renamed)

	// An earlier release admitted a version without giving it a node in the same step.
	admitWithoutNode := func(application, version string, replaced int64) string {
		t.Helper()
		id := submit(application, version)
		prepared, err := server.PrepareDeploy(ctx, store, id)
		if err != nil {
			t.Fatal(err)
		}
		instance, err := withoutNode.Place(ctx, prepared)
		if err != nil {
			t.Fatal(err)
		}
		instance.Plan = prepared.Plan
		if _, err := k3s.AdmitDeploy(ctx, store, k3s.DeployOwnerRequest{Start: state.DeployStart{SpaceID: spaceID, ProjectID: projectID, OperationID: id,
			OperationVersion: prepared.OperationVersion, RevisionID: head.RevisionID, RevisionVersion: head.Version, IdempotencyKey: "deploy-worker-start-v1"},
			SlotID: application + "/0", GenerationID: id, ReplacedVersion: replaced, Instance: instance}, ""); err != nil {
			t.Fatal(err)
		}
		return id
	}
	for _, update := range []struct {
		version  string
		replaced int64
	}{{"d", 0}, {"e", 1}} { // another name, and then a newer version under that name
		id := admitWithoutNode("shop", update.version, update.replaced)
		if err := withoutNode.RunOnce(ctx); err == nil || !strings.Contains(err.Error(), "set agent-node-id") {
			t.Fatalf("update %s without a node does not say what is missing: %v", update.version, err)
		}
		if got := status(id); got != state.OperationRunning {
			t.Fatalf("update %s without a node is %s", update.version, got)
		}
		admit()
		leftToNode("node named again", id)
	}
}

func TestNewerDeployEndsTheOneItSupersedes(t *testing.T) {
	fixture, runtime := enrollAgent(t), newNodeRuntime(t)
	fixture.stopServer()
	awaitExit(t, fixture.serverDone, 130, 5*time.Second, "first server")
	config, target := writeAgentDeployConfig(t, fixture, runtime, fixture.nodeID)
	endpoint, agentAddress, _, _ := runAgentListenerServer(t, append(slices.Clone(fixture.serveArgs), "--deploy-config", config))
	app := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(app.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	deploy := func(version string) (<-chan int, *bytes.Buffer) {
		manifest := writeTestFile(t, "chmura.yaml", fmt.Sprintf("version: 1\nname: shop\napplications:\n  web:\n    source: {image: ghcr.io/acme/web@sha256:%s}\n    ports:\n      web: {number: %d, protocol: tcp}\n    health:\n      check:\n        tcp: {port: web}\n",
			strings.Repeat(version, 64), app.Listener.Addr().(*net.TCPAddr).Port))
		done, diagnostics := make(chan int, 1), &bytes.Buffer{}
		go func() {
			done <- cli.ExecuteContext(ctx, []string{"deploy", target, "--endpoint", endpoint, "--ca-cert", fixture.serverCert, "--file", manifest}, io.Discard, diagnostics)
		}()
		return done, diagnostics
	}
	// No agent is connected, so the first deploy cannot finish by itself.
	first, diagnostics := deploy("a")
	stillRunning(t, first, 2*time.Second, "first deploy")
	second, _ := deploy("b")
	awaitExit(t, first, cli.ExitError, 5*time.Second, "superseded deploy")
	if !strings.Contains(diagnostics.String(), "superseded") {
		t.Fatalf("superseded deploy does not name its cause: %s", diagnostics.String())
	}
	startAgentConnect(t, executorArgs(agentAddress, fixture, runtime)...)
	awaitExit(t, second, cli.ExitOK, 15*time.Second, "newer deploy")
}

func TestFailedApplicationRestartsInItsSlot(t *testing.T) {
	fixture, runtime := enrollAgent(t), newNodeRuntime(t)
	fixture.stopServer()
	awaitExit(t, fixture.serverDone, 130, 5*time.Second, "first server")
	config, target := writeAgentDeployConfig(t, fixture, runtime, fixture.nodeID)
	endpoint, agentAddress, _, _ := runAgentListenerServer(t, append(slices.Clone(fixture.serveArgs), "--deploy-config", config))
	startAgentConnect(t, executorArgs(agentAddress, fixture, runtime)...)
	app := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(app.Close)
	manifest := writeTestFile(t, "chmura.yaml", fmt.Sprintf("version: 1\nname: shop\napplications:\n  web:\n    source: {image: ghcr.io/acme/web@sha256:%s}\n    ports:\n      web: {number: %d, protocol: tcp}\n    health:\n      check:\n        tcp: {port: web}\n",
		strings.Repeat("a", 64), app.Listener.Addr().(*net.TCPAddr).Port))
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	run := func(args ...string) string {
		t.Helper()
		var out, diagnostics bytes.Buffer
		if code := cli.ExecuteContext(ctx, append(args, "--endpoint", endpoint, "--ca-cert", fixture.serverCert), &out, &diagnostics); code != cli.ExitOK {
			t.Fatalf("%s exited %d: %s", args[0], code, diagnostics.String())
		}
		return out.String()
	}
	run("deploy", target, "--file", manifest)

	var alone atomic.Bool
	runtime.onCreate = func() { alone.Store(runtime.count() == 1) }
	awaitStatus := func(want ...string) {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(50 * time.Millisecond) {
			status := run("status", target)
			if !slices.ContainsFunc(want, func(line string) bool { return !strings.Contains(status, line) }) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("status does not show %q: %s", want, status)
			}
		}
	}
	runtime.crash()
	awaitStatus("Restarts: 1", "First readiness recorded: yes")
	if creates := runtime.creates.Load(); creates != 2 {
		t.Fatalf("one failure led to %d instances, want 2", creates)
	}
	if !alone.Load() {
		t.Fatal("the restart started before the failed instance was gone")
	}

	// Logs come from the restarted process.
	store, err := sqlite.Open(ctx, fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	space, project, _ := strings.Cut(target, "/")
	if process, err := store.GetProjectLogProcess(ctx, space, project, ""); err != nil || !process.EverReady || process.Terminal != nil {
		t.Fatalf("logs do not follow the restart: %+v, %v", process, err)
	}

	// An application that keeps failing must wait before its next restart.
	runtime.crash()
	awaitStatus("runtime-exit")
	time.Sleep(3 * time.Second)
	if creates := runtime.creates.Load(); creates != 2 {
		t.Fatalf("the second failure in a row was restarted at once (%d instances)", creates)
	}

	// A deploy does not wait for that delay.
	fixed := strings.Replace(manifest, "chmura.yaml", "fixed.yaml", 1)
	content, err := os.ReadFile(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(fixed, []byte(strings.Replace(string(content), strings.Repeat("a", 64), strings.Repeat("b", 64), 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	run("deploy", target, "--file", fixed)
	if status := run("status", target); strings.Contains(status, "Restarts:") {
		t.Fatalf("a new deploy inherited restarts: %s", status)
	}
}

// The application starts only while something it needs is up. It fails while
// that is down for longer than its startup-timeout, and nobody deploys again.
func TestApplicationIsRestartedUntilItStarts(t *testing.T) {
	fixture, runtime := enrollAgent(t), newNodeRuntime(t)
	fixture.stopServer()
	awaitExit(t, fixture.serverDone, 130, 5*time.Second, "first server")
	config, target := writeAgentDeployConfig(t, fixture, runtime, fixture.nodeID)
	endpoint, agentAddress, _, _ := runAgentListenerServer(t, append(slices.Clone(fixture.serveArgs), "--deploy-config", config))
	startAgentConnect(t, executorArgs(agentAddress, fixture, runtime)...)
	app, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := app.Addr().(*net.TCPAddr)
	manifest := writeTestFile(t, "chmura.yaml", fmt.Sprintf("version: 1\nname: shop\napplications:\n  web:\n    source: {image: ghcr.io/acme/web@sha256:%s}\n    ports:\n      web: {number: %d, protocol: tcp}\n    health:\n      startup-timeout: 1s\n      check:\n        tcp: {port: web}\n        interval: 100ms\n",
		strings.Repeat("a", 64), address.Port))
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Second)
	defer cancel()
	run := func(args ...string) string {
		t.Helper()
		var out, diagnostics bytes.Buffer
		if code := cli.ExecuteContext(ctx, append(args, "--endpoint", endpoint, "--ca-cert", fixture.serverCert), &out, &diagnostics); code != cli.ExitOK {
			t.Fatalf("%s exited %d: %s", args[0], code, diagnostics.String())
		}
		return out.String()
	}
	awaitStatus := func(within time.Duration, want ...string) {
		t.Helper()
		for deadline := time.Now().Add(within); ; time.Sleep(50 * time.Millisecond) {
			status := run("status", target)
			if !slices.ContainsFunc(want, func(line string) bool { return !strings.Contains(status, line) }) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("status does not show %q: %s", want, status)
			}
		}
	}
	run("deploy", target, "--file", manifest)

	app.Close()
	runtime.crash()
	awaitStatus(10*time.Second, "Restarts: 1", string(state.ProcessStartupTimeout))
	if logs := run("logs", target); logs == "" {
		t.Fatal("no logs explain the missed startup deadline")
	}
	if app, err = net.Listen("tcp", address.String()); err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	awaitStatus(20*time.Second, "Restarts: 2", "First readiness recorded: yes")
	if instances := runtime.count(); instances != 1 {
		t.Fatalf("the application runs in %d instances, want 1", instances)
	}
}

func TestRestartDelayDoesNotTrustTheNode(t *testing.T) {
	for _, test := range []struct {
		name    string
		prepare func(*nodeRuntime)
		creates int32 // instances a few seconds after the first failure
	}{
		{"node clock ahead", func(runtime *nodeRuntime) { runtime.clockAhead = time.Hour }, 2},
		// Kubernetes reports the Unix epoch as the start of a container that
		// could not be started. That is not a long and stable run.
		{"container never started", func(runtime *nodeRuntime) {
			runtime.shape = func(pod *corev1.Pod) {
				pod.Status.Phase = corev1.PodFailed
				pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					ContainerID: pod.Status.ContainerStatuses[0].ContainerID, ExitCode: 128, Reason: "StartError",
					StartedAt: metav1.NewTime(time.Unix(0, 0)), FinishedAt: metav1.Now()}}
			}
		}, 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture, runtime := enrollAgent(t), newNodeRuntime(t)
			fixture.stopServer()
			awaitExit(t, fixture.serverDone, 130, 5*time.Second, "first server")
			config, target := writeAgentDeployConfig(t, fixture, runtime, fixture.nodeID)
			endpoint, agentAddress, _, _ := runAgentListenerServer(t, append(slices.Clone(fixture.serveArgs), "--deploy-config", config))
			startAgentConnect(t, executorArgs(agentAddress, fixture, runtime)...)
			app := httptest.NewServer(http.NotFoundHandler())
			t.Cleanup(app.Close)
			manifest := writeTestFile(t, "chmura.yaml", fmt.Sprintf("version: 1\nname: shop\napplications:\n  web:\n    source: {image: ghcr.io/acme/web@sha256:%s}\n    ports:\n      web: {number: %d, protocol: tcp}\n    health:\n      check:\n        tcp: {port: web}\n",
				strings.Repeat("a", 64), app.Listener.Addr().(*net.TCPAddr).Port))
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			var diagnostics bytes.Buffer
			if code := cli.ExecuteContext(ctx, []string{"deploy", target, "--endpoint", endpoint, "--ca-cert", fixture.serverCert, "--file", manifest}, io.Discard, &diagnostics); code != cli.ExitOK {
				t.Fatalf("deploy exited %d: %s", code, diagnostics.String())
			}
			test.prepare(runtime)
			runtime.crash()
			time.Sleep(8 * time.Second)
			if creates := runtime.creates.Load(); creates != test.creates {
				t.Fatalf("one node failure led to %d instances, want %d", creates, test.creates)
			}
		})
	}
}

func TestLastWorkingVersionKeepsRunning(t *testing.T) {
	fixture, runtime := enrollAgent(t), newNodeRuntime(t)
	fixture.stopServer()
	awaitExit(t, fixture.serverDone, 130, 5*time.Second, "first server")
	config, target := writeAgentDeployConfig(t, fixture, runtime, fixture.nodeID)
	endpoint, agentAddress, _, _ := runAgentListenerServer(t, append(slices.Clone(fixture.serveArgs), "--deploy-config", config))
	startAgentConnect(t, executorArgs(agentAddress, fixture, runtime)...)
	app, closed := httptest.NewServer(http.NotFoundHandler()), httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(app.Close)
	port, closedPort := app.Listener.Addr().(*net.TCPAddr).Port, closed.Listener.Addr().(*net.TCPAddr).Port
	closed.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	image := func(version string) string { return "ghcr.io/acme/web@sha256:" + strings.Repeat(version, 64) }
	deploy := func(image string, port int) <-chan int {
		manifest := writeTestFile(t, "chmura.yaml", fmt.Sprintf("version: 1\nname: shop\napplications:\n  web:\n    source: {image: %s}\n    ports:\n      web: {number: %d, protocol: tcp}\n    health:\n      check:\n        tcp: {port: web}\n", image, port))
		done := make(chan int, 1)
		go func() {
			done <- cli.ExecuteContext(ctx, []string{"deploy", target, "--endpoint", endpoint, "--ca-cert", fixture.serverCert, "--file", manifest}, io.Discard, io.Discard)
		}()
		return done
	}
	// expect waits until exactly these versions run.
	expect := func(moment string, versions ...string) {
		t.Helper()
		var wanted []string
		for _, version := range versions {
			wanted = append(wanted, image(version))
		}
		for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(20 * time.Millisecond) {
			got := runtime.running()
			if slices.Equal(got, wanted) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: %v run, want %v", moment, got, wanted)
			}
		}
	}
	// earlier waits until the status shows these facts about the earlier version,
	// or without facts, no earlier version.
	earlier := func(moment string, facts ...string) {
		t.Helper()
		for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(20 * time.Millisecond) {
			var out, diagnostics bytes.Buffer
			if code := cli.ExecuteContext(ctx, []string{"status", target, "--endpoint", endpoint, "--ca-cert", fixture.serverCert}, &out, &diagnostics); code != cli.ExitOK {
				t.Fatalf("%s: status exited %d: %s", moment, code, diagnostics.String())
			}
			_, section, listed := strings.Cut(out.String(), "Earlier version")
			if listed == (len(facts) > 0) && !slices.ContainsFunc(facts, func(fact string) bool { return !strings.Contains(section, fact) }) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: want earlier version %q in status: %s", moment, facts, out.String())
			}
		}
	}
	awaitExit(t, deploy(image("a"), port), cli.ExitOK, 10*time.Second, "first deploy")
	earlier("only one version")

	// An update starts and does not become ready. The version that serves fails
	// in the meantime and must come back.
	pending := deploy(image("b"), closedPort)
	expect("update starting", "a", "b")
	runtime.crash(image("a"))
	expect("serving version failed", "b")
	expect("serving version restarted during the update", "a", "b")
	earlier("restart during the update", "(version 1)", "Restarts: 1", "First readiness recorded: yes")

	// Both versions run, and each one has its own logs.
	logs := func(want int, args ...string) (string, string) {
		t.Helper()
		var out, diagnostics bytes.Buffer
		args = append([]string{"logs", target, "--endpoint", endpoint, "--ca-cert", fixture.serverCert}, args...)
		if code := cli.ExecuteContext(ctx, args, &out, &diagnostics); code != want {
			t.Fatalf("%q exited %d, want %d: %s", args, code, want, diagnostics.String())
		}
		return out.String(), diagnostics.String()
	}
	var status bytes.Buffer
	if code := cli.ExecuteContext(ctx, []string{"status", target, "--endpoint", endpoint, "--ca-cert", fixture.serverCert}, &status, io.Discard); code != cli.ExitOK {
		t.Fatalf("status exited %d", code)
	}
	listed := regexp.MustCompile(`(\S+) \(version \d+\)`).FindAllStringSubmatch(status.String(), -1)
	if len(listed) != 2 {
		t.Fatalf("status does not show the revisions of both versions: %s", status.String())
	}
	current, serving := listed[0][1], listed[1][1]
	for revision, version := range map[string]string{serving: "a", current: "b"} {
		if out, _ := logs(cli.ExitOK, "--revision", revision); !strings.Contains(out, image(version)) {
			t.Fatalf("logs of revision %s are not from version %s: %q", revision, version, out)
		}
	}
	if out, _ := logs(cli.ExitOK); !strings.Contains(out, image("b")) {
		t.Fatalf("logs without a revision are not from the current deploy: %q", out)
	}

	// The next deploy cancels the update, but fails before it starts.
	awaitExit(t, deploy("ghcr.io/acme/web:latest", port), cli.ExitError, 10*time.Second, "deploy without a digest")
	awaitExit(t, pending, cli.ExitError, 5*time.Second, "superseded update")
	expect("superseded update stopped", "a")

	// The serving version is waiting for its next restart when a bad update comes.
	runtime.exits.Store(true)
	runtime.crash(image("a"))
	expect("serving version failed again")
	earlier("failure after a failed update", "(version 1)", "runtime-exit")
	awaitExit(t, deploy(image("c"), port), cli.ExitError, 10*time.Second, "failed update")
	runtime.exits.Store(false)
	for deadline := time.Now().Add(25 * time.Second); !slices.Equal(runtime.running(), []string{image("a")}); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the last working version did not come back: %v run", runtime.running())
		}
	}
	awaitExit(t, deploy(image("d"), port), cli.ExitOK, 10*time.Second, "good update")
	expect("good update", "d")
	earlier("good update")
	if out, diagnostics := logs(cli.ExitError, "--revision", serving); out != "" || !strings.Contains(diagnostics, "chmura status") {
		t.Fatalf("logs of a replaced version: %q, %q", out, diagnostics)
	}
}

// A manifest that names its application differently is an update of the project:
// the application under the old name serves until the new one is ready.
func TestRenamedApplicationReplacesTheEarlierOne(t *testing.T) {
	fixture, runtime := enrollAgent(t), newNodeRuntime(t)
	fixture.stopServer()
	awaitExit(t, fixture.serverDone, 130, 5*time.Second, "first server")
	serverConfig, target := writeAgentDeployConfig(t, fixture, runtime, "")
	content, err := os.ReadFile(serverConfig)
	if err != nil {
		t.Fatal(err)
	}
	agentConfig := writeTestFile(t, "agent.json", strings.Replace(string(content), `"agent-node-id":""`, fmt.Sprintf(`"agent-node-id":%q`, fixture.nodeID), 1))
	app := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(app.Close)
	port := app.Listener.Addr().(*net.TCPAddr).Port
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	image := func(version string) string { return "ghcr.io/acme/web@sha256:" + strings.Repeat(version, 64) }
	deploy := func(endpoint, name, version string, want int) string {
		t.Helper()
		manifest := writeTestFile(t, "chmura.yaml", fmt.Sprintf("version: 1\nname: shop\napplications:\n  %s:\n    source: {image: %s}\n    ports:\n      web: {number: %d, protocol: tcp}\n    health:\n      check:\n        tcp: {port: web}\n",
			name, image(version), port))
		var diagnostics bytes.Buffer
		if code := cli.ExecuteContext(ctx, []string{"deploy", target, "--endpoint", endpoint, "--ca-cert", fixture.serverCert, "--file", manifest}, io.Discard, &diagnostics); code != want {
			t.Fatalf("deploy of %s exited %d, want %d: %s", name, code, want, diagnostics.String())
		}
		return diagnostics.String()
	}
	// expect waits until exactly these versions run and the status lists the
	// slots of the earlier ones.
	expect := func(endpoint, moment string, versions []string, earlier ...string) {
		t.Helper()
		var wanted []string
		for _, version := range versions {
			wanted = append(wanted, image(version))
		}
		for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(20 * time.Millisecond) {
			var out, diagnostics bytes.Buffer
			if code := cli.ExecuteContext(ctx, []string{"status", target, "--endpoint", endpoint, "--ca-cert", fixture.serverCert}, &out, &diagnostics); code != cli.ExitOK {
				t.Fatalf("%s: status exited %d: %s", moment, code, diagnostics.String())
			}
			got, listed := runtime.running(), strings.Count(out.String(), "Earlier version") == len(earlier)
			for _, slot := range earlier {
				listed = listed && strings.Contains(out.String(), slot)
			}
			if listed && slices.Equal(got, wanted) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: %v run, want %v, with earlier versions %q in status: %s", moment, got, wanted, earlier, out.String())
			}
		}
	}

	// Without an agent the server cannot stop the old name, so it must not start the new one.
	endpoint, _, stop, done := runAgentListenerServer(t, append(slices.Clone(fixture.serveArgs), "--deploy-config", serverConfig))
	deploy(endpoint, "web", "a", cli.ExitOK)
	if diagnostics := deploy(endpoint, "site", "b", cli.ExitError); !strings.Contains(diagnostics, "agent-node-required") {
		t.Fatalf("a renamed application without an agent node does not say what is missing: %s", diagnostics)
	}
	expect(endpoint, "renamed without an agent node", []string{"a"}, "web/0")
	stop()
	awaitExit(t, done, 130, 5*time.Second, "server without an agent node")

	// The agent takes over the application that the server started.
	endpoint, agentAddress, _, _ := runAgentListenerServer(t, append(slices.Clone(fixture.serveArgs), "--deploy-config", agentConfig))
	startAgentConnect(t, executorArgs(agentAddress, fixture, runtime)...)
	runtime.exits.Store(true)
	deploy(endpoint, "site", "b", cli.ExitError)
	expect(endpoint, "failed rename", []string{"a"}, "web/0")
	runtime.exits.Store(false)
	runtime.crash(image("a"))
	expect(endpoint, "old name restarted after a failed rename", []string{"a"}, "web/0")

	var sawBoth atomic.Bool
	runtime.onCreate = func() { sawBoth.Store(runtime.count() >= 2) }
	deploy(endpoint, "shop", "c", cli.ExitOK)
	expect(endpoint, "renamed", []string{"c"})
	if !sawBoth.Load() {
		t.Fatal("the old name stopped before the new one started")
	}
	deploy(endpoint, "web", "d", cli.ExitOK)
	expect(endpoint, "renamed back", []string{"d"})
}

// earlierRelease is the store as the worker of an earlier release saw it, which
// did not look for the application under another name.
type earlierRelease struct{ server.DeployWorkerStore }

func (earlierRelease) ListCurrentGenerations(context.Context, string) ([]state.Generation, error) {
	return nil, nil
}

// Earlier releases of a server without an agent node started a renamed
// application next to the one under the old name.
func TestAgentTakesOverApplicationsThatTheServerLeftAfterARename(t *testing.T) {
	fixture, runtime := enrollAgent(t), newNodeRuntime(t)
	fixture.stopServer()
	awaitExit(t, fixture.serverDone, 130, 5*time.Second, "first server")
	serverConfig, target := writeAgentDeployConfig(t, fixture, runtime, "")
	content, err := os.ReadFile(serverConfig)
	if err != nil {
		t.Fatal(err)
	}
	agentConfig := writeTestFile(t, "agent.json", strings.Replace(string(content), `"agent-node-id":""`, fmt.Sprintf(`"agent-node-id":%q`, fixture.nodeID), 1))
	app := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(app.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	image := func(version string) string { return "ghcr.io/acme/web@sha256:" + strings.Repeat(version, 64) }

	store, err := sqlite.Open(ctx, fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	worker, err := configureProjectDeploy(ctx, http.NewServeMux(), store, serverConfig, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	worker.Store = earlierRelease{worker.Store}
	spaceID, projectID, _ := strings.Cut(target, "/")
	var last state.RevisionSelection
	for _, deploy := range []struct{ name, version string }{{"web", "a"}, {"site", "b"}} {
		accepted, _, err := store.AcceptDeploy(ctx, state.DeployRequest{SpaceID: spaceID, ProjectID: projectID, IdempotencyKey: deploy.name,
			ExpectedVersion: last.Version, ExpectedRevisionID: last.RevisionID,
			Manifest: []byte(fmt.Sprintf("version: 1\nname: shop\napplications:\n  %s:\n    source: {image: %s}\n    ports:\n      web: {number: %d, protocol: tcp}\n    health:\n      check:\n        tcp: {port: web}\n",
				deploy.name, image(deploy.version), app.Listener.Addr().(*net.TCPAddr).Port))})
		if err != nil {
			t.Fatal(err)
		}
		last = accepted.Selection
		if err := worker.RunOnce(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if got := runtime.running(); !slices.Equal(got, []string{image("a"), image("b")}) {
		t.Fatalf("the earlier release runs %v, want both applications", got)
	}
	status := func(endpoint string) string {
		t.Helper()
		var out, diagnostics bytes.Buffer
		if code := cli.ExecuteContext(ctx, []string{"status", target, "--endpoint", endpoint, "--ca-cert", fixture.serverCert}, &out, &diagnostics); code != cli.ExitOK {
			t.Fatalf("status exited %d: %s", code, diagnostics.String())
		}
		return out.String()
	}

	endpoint, _, stop, done := runAgentListenerServer(t, append(slices.Clone(fixture.serveArgs), "--deploy-config", serverConfig))
	if out := status(endpoint); runtime.count() != 2 || !strings.Contains(out, "web/0") {
		t.Fatalf("status hides the application that nothing stops, with %d instances: %s", runtime.count(), out)
	}
	stop()
	awaitExit(t, done, 130, 5*time.Second, "upgraded server without an agent node")

	// Nothing noticed that the renamed application failed in the meantime.
	runtime.crash(image("b"))
	endpoint, agentAddress, _, _ := runAgentListenerServer(t, append(slices.Clone(fixture.serveArgs), "--deploy-config", agentConfig))
	startAgentConnect(t, executorArgs(agentAddress, fixture, runtime)...)
	for deadline := time.Now().Add(15 * time.Second); runtime.count() != 1 || !slices.Equal(runtime.running(), []string{image("b")}); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("after the agent took over: %v run in %d instances, want only the renamed application", runtime.running(), runtime.count())
		}
	}
	if out := status(endpoint); strings.Contains(out, "web/0") {
		t.Fatalf("status still lists the stopped application: %s", out)
	}
}

// A version that missed its startup deadline is stopped, but its logs show why.
func TestLogsStayAfterAStartupTimeout(t *testing.T) {
	for _, mode := range []string{"kept", "not permitted", "given up while it stops"} {
		t.Run(mode, func(t *testing.T) {
			fixture, runtime := enrollAgent(t), newNodeRuntime(t)
			runtime.noPatch.Store(mode == "not permitted")
			runtime.noKubelet.Store(mode == "given up while it stops")
			fixture.stopServer()
			awaitExit(t, fixture.serverDone, 130, 5*time.Second, "first server")
			config, target := writeAgentDeployConfig(t, fixture, runtime, fixture.nodeID)
			endpoint, agentAddress, _, _ := runAgentListenerServer(t, append(slices.Clone(fixture.serveArgs), "--deploy-config", config))
			agent := executorArgs(agentAddress, fixture, runtime)
			_, stopAgent, agentDone := startAgentConnect(t, agent...)
			app, closed := httptest.NewServer(http.NotFoundHandler()), httptest.NewServer(http.NotFoundHandler())
			t.Cleanup(app.Close)
			port, closedPort := app.Listener.Addr().(*net.TCPAddr).Port, closed.Listener.Addr().(*net.TCPAddr).Port
			closed.Close()
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			run := func(args ...string) (int, string, string) {
				var out, diagnostics bytes.Buffer
				code := cli.ExecuteContext(ctx, append(args, "--endpoint", endpoint, "--ca-cert", fixture.serverCert), &out, &diagnostics)
				return code, out.String(), diagnostics.String()
			}
			image := func(version string) string { return "ghcr.io/acme/web@sha256:" + strings.Repeat(version, 64) }
			deploy := func(version string, port, want int) {
				t.Helper()
				manifest := writeTestFile(t, "chmura.yaml", fmt.Sprintf("version: 1\nname: shop\napplications:\n  web:\n    source: {image: %s}\n    ports:\n      web: {number: %d, protocol: tcp}\n    health:\n      startup-timeout: 1s\n      check:\n        tcp: {port: web}\n        interval: 100ms\n", image(version), port))
				if code, _, diagnostics := run("deploy", target, "--file", manifest); code != want {
					t.Fatalf("deploy of %s exited %d, want %d: %s", version, code, want, diagnostics)
				}
			}
			// expect waits until these versions run in this many instances.
			expect := func(moment string, instances int, versions ...string) {
				t.Helper()
				var wanted []string
				for _, version := range versions {
					wanted = append(wanted, image(version))
				}
				for deadline := time.Now().Add(15 * time.Second); runtime.count() != instances || !slices.Equal(runtime.running(), wanted); time.Sleep(20 * time.Millisecond) {
					if time.Now().After(deadline) {
						t.Fatalf("%s: %v run in %d instances, want %v in %d", moment, runtime.running(), runtime.count(), wanted, instances)
					}
				}
			}
			logsExplainFailure := func(moment string) {
				t.Helper()
				if code, out, diagnostics := run("logs", target); code != cli.ExitOK || !strings.Contains(out, image("b")) {
					t.Fatalf("%s: logs exited %d with %q: %s", moment, code, out, diagnostics)
				}
			}

			deploy("a", port, cli.ExitOK)
			deploy("b", closedPort, cli.ExitError)
			if mode == "given up while it stops" {
				expect("still stopping", 2, "a", "b")
				deploy("d", port, cli.ExitOK)
				expect("replaced", 1, "d")
				return
			}
			if mode == "not permitted" {
				// The process must not run on, so the instance goes with its logs.
				expect("timed out without the permission", 1, "a")
				if code, _, _ := run("logs", target); code != cli.ExitConflict {
					t.Fatalf("logs of a removed instance exited %d", code)
				}
				return
			}
			expect("timed out", 2, "a")
			logsExplainFailure("timed out")
			stopAgent()
			awaitExit(t, agentDone, 130, 5*time.Second, "agent")
			_, _, agentDone = startAgentConnect(t, agent...)
			stillRunning(t, agentDone, 2*time.Second, "restarted agent")
			expect("agent restarted", 2, "a")
			logsExplainFailure("agent restarted")

			// The next deploy removes it, also when it fails.
			deploy("c", closedPort, cli.ExitError)
			expect("next deploy timed out", 2, "a")
			if code, out, _ := run("logs", target); code != cli.ExitOK || !strings.Contains(out, image("c")) {
				t.Fatalf("logs after the next deploy exited %d with %q", code, out)
			}
			deploy("d", port, cli.ExitOK)
			expect("good deploy", 1, "d")
		})
	}
}
