package servercmd

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/agentcmd"
	"github.com/daropotter/chmura/internal/cli"
	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/tools/clientcmd"
)

const k3sSmokeManifest = `version: 1
name: smoke
applications:
  web:
    source:
      image: docker.io/library/nginx@sha256:5616878291a2eed594aee8db4dade5878cf7edcb475e59193904b198d9b830de
    ports:
      http: {number: 80, protocol: http}
    health:
      check:
        http: {port: http, path: /}
`

// k3sTarget is a generated namespace on the disposable cluster that the
// environment names. The namespace is deleted when the test ends.
type k3sTarget struct {
	kubeconfig, node, namespace string
	client                      coreclient.CoreV1Interface
}

func newK3sTarget(t *testing.T, ctx context.Context) k3sTarget {
	t.Helper()
	kubeconfig, node := os.Getenv("CHMURA_TEST_K3S_KUBECONFIG"), os.Getenv("CHMURA_TEST_K3S_NODE")
	if kubeconfig == "" && node == "" {
		t.Skip("set CHMURA_TEST_K3S_KUBECONFIG and CHMURA_TEST_K3S_NODE to run against k3s")
	}
	if kubeconfig == "" || node == "" {
		t.Fatal("both the test kubeconfig and node are required")
	}
	kubeconfig, err := filepath.Abs(kubeconfig)
	if err != nil {
		t.Fatal(err)
	}
	rest, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		t.Fatal(err)
	}
	client, err := coreclient.NewForConfig(rest)
	if err != nil {
		t.Fatal(err)
	}
	namespaces := client.Namespaces()
	namespace, err := namespaces.Create(ctx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "chmura-smoke-"},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create test namespace: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := namespaces.Delete(ctx, namespace.Name, metav1.DeleteOptions{
			Preconditions: &metav1.Preconditions{UID: &namespace.UID},
		}); err != nil {
			t.Errorf("delete test namespace %s: %v", namespace.Name, err)
		}
	})
	return k3sTarget{kubeconfig: kubeconfig, node: node, namespace: namespace.Name, client: client}
}

// writeDeployConfig writes the project's deploy configuration, for the agent
// of agentNodeID or, when that is empty, for the server itself.
func (k k3sTarget) writeDeployConfig(t *testing.T, spaceID, projectID, agentNodeID string) string {
	t.Helper()
	config, err := json.Marshal(deployConfig{SpaceID: spaceID, ProjectID: projectID, Kubeconfig: k.kubeconfig,
		Namespace: k.namespace, Node: k.node, CPUMilli: 100, MemoryBytes: 64 << 20, AgentNodeID: agentNodeID})
	if err != nil {
		t.Fatal(err)
	}
	return writeTestFile(t, "deploy.json", string(config))
}

func writeTestFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// runCLI runs one successful chmura command and checks that it never prints the credential.
func runCLI(t *testing.T, ctx context.Context, token []byte, cert, endpoint string, args ...string) string {
	t.Helper()
	args = append(args, "--endpoint", endpoint, "--ca-cert", cert)
	var stdout, stderr bytes.Buffer
	code := cli.ExecuteContext(ctx, args, &stdout, &stderr)
	if bytes.Contains(stdout.Bytes(), token) || bytes.Contains(stderr.Bytes(), token) {
		t.Fatal("CLI exposed a credential")
	}
	if code != cli.ExitOK {
		t.Fatalf("%s exited %d: %s", args[0], code, stderr.String())
	}
	return stdout.String()
}

func requireReadySmokeDeploy(t *testing.T, run func(...string) string, target, id string) {
	t.Helper()
	status := run("status", target)
	if id == "" || !strings.Contains(status, id) || !strings.Contains(status, string(state.OperationSucceeded)) ||
		!strings.Contains(status, "First readiness recorded: yes") {
		t.Fatalf("status omitted the successful ready deploy: %s", status)
	}
	if logs := run("logs", target); !strings.Contains(logs, `"GET / HTTP/1.1" 200`) {
		t.Fatal("logs omitted the successful HTTP readiness request")
	}
}

// TestDeployOnK3s is an opt-in acceptance test against a disposable cluster.
func TestDeployOnK3s(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cluster := newK3sTarget(t, ctx)

	dir := t.TempDir()
	path, tokenPath := filepath.Join(dir, "state.db"), filepath.Join(dir, "credential")
	token := writeBootstrapFixture(t, tokenPath)
	t.Setenv("CHMURA_TOKEN", string(token))
	if code := Execute(ctx, initArgs(path, tokenPath), &bytes.Buffer{}, &bytes.Buffer{}); code != cli.ExitOK {
		t.Fatalf("bootstrap exited %d", code)
	}
	cert, key, _ := commandTLSFixture(t)
	run := func(t *testing.T, endpoint string, args ...string) string {
		t.Helper()
		return runCLI(t, ctx, token, cert, endpoint, args...)
	}
	var spaceID, projectID string
	if !t.Run("register resources over HTTPS", func(t *testing.T) {
		endpoint, _ := runDeployServer(t, stateServeArgs(cert, key, path))
		clusterID := strings.TrimSpace(run(t, endpoint, "cluster", "create", "home"))
		spaceID = strings.TrimSpace(run(t, endpoint, "space", "create", "staging", "--cluster", "home"))
		projectID = strings.TrimSpace(run(t, endpoint, "project", "create", spaceID+"/smoke"))
		if clusterID == "" || spaceID == "" || projectID == "" {
			t.Fatal("registration omitted a resource ID")
		}
	}) {
		return
	}
	configPath := cluster.writeDeployConfig(t, spaceID, projectID, "")
	endpoint, _ := runDeployServer(t, append(stateServeArgs(cert, key, path), "--deploy-config", configPath))
	target := spaceID + "/" + projectID
	id := strings.TrimSpace(run(t, endpoint, "deploy", target, "--file", writeTestFile(t, "chmura.yaml", k3sSmokeManifest)))
	requireReadySmokeDeploy(t, func(args ...string) string { return run(t, endpoint, args...) }, target, id)
}

// TestAgentDeployOnK3s is an opt-in acceptance test of the whole agent path
// from an empty installation, with the commands an operator would use.
func TestAgentDeployOnK3s(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	k3s := newK3sTarget(t, ctx)

	dir := t.TempDir()
	path, tokenPath := filepath.Join(dir, "state.db"), filepath.Join(dir, "credential")
	token := writeBootstrapFixture(t, tokenPath)
	t.Setenv("CHMURA_TOKEN", string(token))
	if code := Execute(ctx, initArgs(path, tokenPath), &bytes.Buffer{}, &bytes.Buffer{}); code != cli.ExitOK {
		t.Fatalf("bootstrap exited %d", code)
	}
	cert, key, _ := commandTLSFixture(t)
	caCert, caKey, _ := writeNodeCAFixture(t)
	serveArgs := append(stateServeArgs(cert, key, path), "--node-ca-cert", caCert, "--node-ca-key", caKey, "--agent-listen", "127.0.0.1:0")
	endpoint, _, stop, done := runAgentListenerServer(t, serveArgs)
	run := func(args ...string) string {
		t.Helper()
		return runCLI(t, ctx, token, cert, endpoint, args...)
	}

	clusterID := strings.TrimSpace(run("cluster", "create", "home"))
	run("cluster", "apply", clusterID, "--file", writeTestFile(t, "cluster.yaml", "version: 1\nruntime: {engine: k3s}\nlocations: {room-a: {}}\n"))
	joinToken, identityDir := filepath.Join(dir, "join-token"), filepath.Join(dir, "identity")
	run("node", "token", "create", "--cluster", clusterID, "--location", "room-a", "--token-file", joinToken, "--ttl", "5m")
	var joined, diagnostics bytes.Buffer
	if code := agentcmd.Execute(ctx, []string{"join", "--url", endpoint, "--ca-cert", cert, "--token-file", joinToken, "--identity-dir", identityDir},
		&joined, &diagnostics); code != 0 {
		t.Fatalf("join exited %d: %s", code, diagnostics.String())
	}
	nodeID := strings.TrimSpace(joined.String())
	spaceID := strings.TrimSpace(run("space", "create", "staging", "--cluster", "home"))
	projectID := strings.TrimSpace(run("project", "create", spaceID+"/smoke"))
	stop()
	awaitExit(t, done, 130, 10*time.Second, "first server")

	endpoint, agentAddress, _, _ := runAgentListenerServer(t, append(serveArgs, "--deploy-config", k3s.writeDeployConfig(t, spaceID, projectID, nodeID)))
	connectArgs := append([]string{"--address", agentAddress, "--ca-cert", cert, "--identity-dir", identityDir, "--kubeconfig", k3s.kubeconfig}, fastReconnect...)
	_, stopAgent, agentDone := startAgentConnect(t, connectArgs...)
	target := spaceID + "/" + projectID
	id := strings.TrimSpace(run("deploy", target, "--file", writeTestFile(t, "chmura.yaml", k3sSmokeManifest)))
	requireReadySmokeDeploy(t, run, target, id)

	store, err := sqlite.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if assignments, err := store.ListNodeAssignments(ctx, nodeID); err != nil || len(assignments) != 1 || assignments[0].Generation.OperationID != id {
		t.Fatalf("the deploy was not assigned to the node: %+v, %v", assignments, err)
	}
	onlyPod := func() string {
		t.Helper()
		pods, err := k3s.client.Pods(k3s.namespace).List(ctx, metav1.ListOptions{})
		if err != nil || len(pods.Items) != 1 || pods.Items[0].Spec.NodeName != k3s.node {
			t.Fatalf("want one instance on %s: %+v, %v", k3s.node, pods, err)
		}
		return string(pods.Items[0].UID)
	}
	original := onlyPod()
	stopAgent()
	awaitExit(t, agentDone, 130, 10*time.Second, "agent")
	_, _, agentDone = startAgentConnect(t, connectArgs...)
	stillRunning(t, agentDone, 2*time.Second, "restarted agent")
	if onlyPod() != original {
		t.Fatal("a restarted agent replaced the running instance")
	}

	// awaitSettled waits until the node has stopped every version it must stop.
	awaitSettled := func() string {
		t.Helper()
		for {
			retirements, err := store.ListNodeRetirements(ctx, nodeID)
			if err != nil {
				t.Fatalf("earlier versions were not stopped: %v", err)
			}
			if len(retirements) == 0 {
				return onlyPod()
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	updated := strings.Replace(k3sSmokeManifest, "path: /}", "path: /index.html}", 1)
	id = strings.TrimSpace(run("deploy", target, "--file", writeTestFile(t, "chmura.yaml", updated)))
	if status := run("status", target); id == "" || !strings.Contains(status, id) || !strings.Contains(status, string(state.OperationSucceeded)) {
		t.Fatalf("status omitted the successful update: %s", status)
	}
	second := awaitSettled()
	if second == original {
		t.Fatal("the update left the first version running")
	}

	// Nothing listens on this port, so the version runs but never becomes ready.
	broken := strings.Replace(updated, "number: 80,", "number: 81,", 1)
	broken = strings.Replace(broken, "    health:\n", "    health:\n      startup-timeout: 5s\n", 1)
	diagnostics.Reset()
	args := []string{"deploy", target, "--file", writeTestFile(t, "chmura.yaml", broken), "--endpoint", endpoint, "--ca-cert", cert}
	if code := cli.ExecuteContext(ctx, args, &bytes.Buffer{}, &diagnostics); code != cli.ExitError || !strings.Contains(diagnostics.String(), string(state.ProcessStartupTimeout)) {
		t.Fatalf("the broken update exited %d: %s", code, diagnostics.String())
	}
	if awaitSettled() != second {
		t.Fatal("a failed update did not leave the earlier version running")
	}
}
