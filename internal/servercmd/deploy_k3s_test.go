package servercmd

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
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

// k3sInstallation is an installation built from nothing with the commands an
// operator would use. Its project runs on the agent of one enrolled node.
type k3sInstallation struct {
	k3sTarget
	ctx                            context.Context
	token                          []byte
	cert, endpoint, target, nodeID string
	connectArgs                    []string
	store                          *sqlite.Store
}

func newK3sInstallation(t *testing.T, ctx context.Context) *k3sInstallation {
	t.Helper()
	k := &k3sInstallation{k3sTarget: newK3sTarget(t, ctx), ctx: ctx}
	dir := t.TempDir()
	path, tokenPath := filepath.Join(dir, "state.db"), filepath.Join(dir, "credential")
	k.token = writeBootstrapFixture(t, tokenPath)
	t.Setenv("CHMURA_TOKEN", string(k.token))
	if code := Execute(ctx, initArgs(path, tokenPath), &bytes.Buffer{}, &bytes.Buffer{}); code != cli.ExitOK {
		t.Fatalf("bootstrap exited %d", code)
	}
	cert, key, _ := commandTLSFixture(t)
	caCert, caKey, _ := writeNodeCAFixture(t)
	serveArgs := append(stateServeArgs(cert, key, path), "--node-ca-cert", caCert, "--node-ca-key", caKey, "--agent-listen", "127.0.0.1:0")
	endpoint, _, stop, done := runAgentListenerServer(t, serveArgs)
	k.cert, k.endpoint = cert, endpoint

	clusterID := strings.TrimSpace(k.run(t, "cluster", "create", "home"))
	k.run(t, "cluster", "apply", clusterID, "--file", writeTestFile(t, "cluster.yaml", "version: 1\nruntime: {engine: k3s}\nlocations: {room-a: {}}\n"))
	joinToken, identityDir := filepath.Join(dir, "join-token"), filepath.Join(dir, "identity")
	k.run(t, "node", "token", "create", "--cluster", clusterID, "--location", "room-a", "--token-file", joinToken, "--ttl", "5m")
	var joined, diagnostics bytes.Buffer
	if code := agentcmd.Execute(ctx, []string{"join", "--url", endpoint, "--ca-cert", cert, "--token-file", joinToken, "--identity-dir", identityDir},
		&joined, &diagnostics); code != 0 {
		t.Fatalf("join exited %d: %s", code, diagnostics.String())
	}
	k.nodeID = strings.TrimSpace(joined.String())
	spaceID := strings.TrimSpace(k.run(t, "space", "create", "staging", "--cluster", "home"))
	projectID := strings.TrimSpace(k.run(t, "project", "create", spaceID+"/smoke"))
	k.target = spaceID + "/" + projectID
	stop()
	awaitExit(t, done, 130, 10*time.Second, "first server")

	endpoint, agentAddress, _, _ := runAgentListenerServer(t, append(serveArgs, "--deploy-config", k.writeDeployConfig(t, spaceID, projectID, k.nodeID)))
	k.endpoint = endpoint
	k.connectArgs = append([]string{"--address", agentAddress, "--ca-cert", cert, "--identity-dir", identityDir, "--kubeconfig", k.kubeconfig}, fastReconnect...)
	store, err := sqlite.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	k.store = store
	return k
}

func (k *k3sInstallation) run(t *testing.T, args ...string) string {
	t.Helper()
	return runCLI(t, k.ctx, k.token, k.cert, k.endpoint, args...)
}

func (k *k3sInstallation) deploy(t *testing.T, manifest string) string {
	t.Helper()
	return strings.TrimSpace(k.run(t, "deploy", k.target, "--file", writeTestFile(t, "chmura.yaml", manifest)))
}

// onlyPod returns the single instance of the application.
func (k *k3sInstallation) onlyPod(t *testing.T) corev1.Pod {
	t.Helper()
	pods, err := k.client.Pods(k.namespace).List(k.ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(pods.Items) != 1 || pods.Items[0].Spec.NodeName != k.node {
		t.Fatalf("want one instance on %q, found %v", k.node, describePods(pods.Items))
	}
	return pods.Items[0]
}

func describePods(pods []corev1.Pod) (found []string) {
	for _, pod := range pods {
		found = append(found, fmt.Sprintf("%s (%s) on %q", pod.Name, pod.Status.Phase, pod.Spec.NodeName))
	}
	return found
}

// awaitSettled waits until the node has stopped every version it must stop.
func (k *k3sInstallation) awaitSettled(t *testing.T) corev1.Pod {
	t.Helper()
	k.awaitRetired(t)
	return k.onlyPod(t)
}

func (k *k3sInstallation) awaitRetired(t *testing.T) {
	t.Helper()
	for {
		retirements, err := k.store.ListNodeRetirements(k.ctx, k.nodeID)
		if err != nil {
			t.Fatalf("earlier versions were not stopped: %v", err)
		}
		if len(retirements) == 0 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// awaitFailedUpdate waits until the update that missed its startup deadline has
// stopped. Its instance keeps the logs beside the serving one, which it returns.
func (k *k3sInstallation) awaitFailedUpdate(t *testing.T) corev1.Pod {
	t.Helper()
	k.awaitRetired(t)
	pods, err := k.client.Pods(k.namespace).List(k.ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	stopped := func(pod corev1.Pod) bool {
		return pod.Status.Phase == corev1.PodFailed && len(pod.Status.ContainerStatuses) == 1 && pod.Status.ContainerStatuses[0].State.Terminated != nil
	}
	failed := slices.IndexFunc(pods.Items, stopped)
	if len(pods.Items) != 2 || failed < 0 || pods.Items[1-failed].Status.Phase != corev1.PodRunning {
		t.Fatalf("want a serving and a stopped instance, found %v", describePods(pods.Items))
	}
	if k.requireLogs(t, cli.ExitOK) {
		t.Fatal("the logs of the failed update show an answered readiness check")
	}
	return pods.Items[1-failed]
}

// awaitStatus waits until the status shows every wanted line.
func (k *k3sInstallation) awaitStatus(t *testing.T, want ...string) {
	t.Helper()
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(200 * time.Millisecond) {
		status, missing := k.run(t, "status", k.target), false
		for _, line := range want {
			missing = missing || !strings.Contains(status, line)
		}
		if !missing {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("status does not show %q: %s", want, status)
		}
	}
}

// awaitEarlierVersion waits until the status shows the version of the first
// deploy as still in place, running, and restarted this many times. It returns the
// revision that the status names.
func (k *k3sInstallation) awaitEarlierVersion(t *testing.T, restarts string) string {
	t.Helper()
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(200 * time.Millisecond) {
		status := k.run(t, "status", k.target)
		_, earlier, _ := strings.Cut(status, "Earlier version still in place")
		if strings.Contains(earlier, "(version 1)") && strings.Contains(earlier, restarts) &&
			strings.Contains(earlier, "First readiness recorded: yes") && !strings.Contains(earlier, "Process outcome") {
			revision, _, _ := strings.Cut(strings.TrimPrefix(earlier, ": "), " ")
			return revision
		}
		if time.Now().After(deadline) {
			t.Fatalf("status does not show the first version working after %q: %s", restarts, status)
		}
	}
}

// requireLogs reads logs with these arguments, expects this exit code and reports
// whether they show an answered readiness check. A version that never became
// ready answered none.
func (k *k3sInstallation) requireLogs(t *testing.T, want int, args ...string) bool {
	t.Helper()
	args = append([]string{"logs", k.target, "--endpoint", k.endpoint, "--ca-cert", k.cert}, args...)
	var out, diagnostics bytes.Buffer
	if code := cli.ExecuteContext(k.ctx, args, &out, &diagnostics); code != want || (out.Len() > 0) != (want == cli.ExitOK) {
		t.Fatalf("%q exited %d with %d bytes, want %d: %s", args, code, out.Len(), want, diagnostics.String())
	}
	return strings.Contains(out.String(), `"GET / HTTP/1.1" 200`)
}

// exit ends the application's process inside the instance.
func (k *k3sInstallation) exit(t *testing.T, pod corev1.Pod) {
	t.Helper()
	if out, err := exec.CommandContext(k.ctx, "kubectl", "--kubeconfig", k.kubeconfig, "--namespace", k.namespace,
		"exec", pod.Name, "--", "nginx", "-s", "stop").CombinedOutput(); err != nil {
		t.Fatalf("stop the application: %v: %s", err, out)
	}
}

// awaitOtherPod waits for a running instance that is none of the known ones.
func (k *k3sInstallation) awaitOtherPod(t *testing.T, known ...corev1.Pod) corev1.Pod {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		pods, err := k.client.Pods(k.namespace).List(k.ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatal(err)
		}
		for _, pod := range pods.Items {
			if pod.Status.Phase == corev1.PodRunning && !slices.ContainsFunc(known, func(other corev1.Pod) bool { return other.UID == pod.UID }) {
				return pod
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no new instance runs beside %d known ones: %d in total", len(known), len(pods.Items))
		}
	}
}

// TestAgentDeployOnK3s is an opt-in acceptance test of the whole agent path.
func TestAgentDeployOnK3s(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	k3s := newK3sInstallation(t, ctx)
	_, stopAgent, agentDone := startAgentConnect(t, k3s.connectArgs...)
	id := k3s.deploy(t, k3sSmokeManifest)
	requireReadySmokeDeploy(t, func(args ...string) string { return k3s.run(t, args...) }, k3s.target, id)
	if assignments, err := k3s.store.ListNodeAssignments(ctx, k3s.nodeID); err != nil || len(assignments) != 1 || assignments[0].Generation.OperationID != id {
		t.Fatalf("the deploy was not assigned to the node: %+v, %v", assignments, err)
	}
	original := k3s.onlyPod(t).UID
	stopAgent()
	awaitExit(t, agentDone, 130, 10*time.Second, "agent")
	_, _, agentDone = startAgentConnect(t, k3s.connectArgs...)
	stillRunning(t, agentDone, 2*time.Second, "restarted agent")
	if k3s.onlyPod(t).UID != original {
		t.Fatal("a restarted agent replaced the running instance")
	}

	updated := strings.Replace(k3sSmokeManifest, "path: /}", "path: /index.html}", 1)
	id = k3s.deploy(t, updated)
	if status := k3s.run(t, "status", k3s.target); id == "" || !strings.Contains(status, id) || !strings.Contains(status, string(state.OperationSucceeded)) {
		t.Fatalf("status omitted the successful update: %s", status)
	}
	second := k3s.awaitSettled(t).UID
	if second == original {
		t.Fatal("the update left the first version running")
	}

	// Nothing listens on this port, so the version runs but never becomes ready.
	broken := strings.Replace(updated, "number: 80,", "number: 81,", 1)
	broken = strings.Replace(broken, "    health:\n", "    health:\n      startup-timeout: 5s\n", 1)
	var diagnostics bytes.Buffer
	args := []string{"deploy", k3s.target, "--file", writeTestFile(t, "chmura.yaml", broken), "--endpoint", k3s.endpoint, "--ca-cert", k3s.cert}
	if code := cli.ExecuteContext(ctx, args, &bytes.Buffer{}, &diagnostics); code != cli.ExitError || !strings.Contains(diagnostics.String(), string(state.ProcessStartupTimeout)) {
		t.Fatalf("the broken update exited %d: %s", code, diagnostics.String())
	}
	if k3s.awaitFailedUpdate(t).UID != second {
		t.Fatal("a failed update did not leave the earlier version running")
	}
}

// TestAgentRestartOnK3s is an opt-in acceptance test of the restart of an
// application that fails after it was ready. It needs kubectl to end a process.
func TestAgentRestartOnK3s(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	k3s := newK3sInstallation(t, ctx)
	_, stopAgent, agentDone := startAgentConnect(t, k3s.connectArgs...)
	k3s.deploy(t, k3sSmokeManifest)
	failedAt := func(pod corev1.Pod) time.Time {
		t.Helper()
		for {
			current, err := k3s.client.Pods(k3s.namespace).Get(ctx, pod.Name, metav1.GetOptions{})
			if err != nil {
				t.Fatalf("read the failed instance: %v", err)
			}
			if ended := current.Status.ContainerStatuses[0].State.Terminated; ended != nil {
				return ended.FinishedAt.Time
			}
			time.Sleep(50 * time.Millisecond)
		}
	}

	first := k3s.onlyPod(t)
	k3s.exit(t, first)
	k3s.awaitStatus(t, "Restarts: 1", "First readiness recorded: yes")
	second := k3s.awaitSettled(t)
	if second.UID == first.UID || second.Spec.Containers[0].Image != first.Spec.Containers[0].Image {
		t.Fatal("the restart did not replace the failed instance with the same version")
	}
	if logs := k3s.run(t, "logs", k3s.target); !strings.Contains(logs, `"GET / HTTP/1.1" 200`) {
		t.Fatal("logs do not follow the restarted process")
	}

	// The agent finds a failure from the time it was away. It is the second in
	// a row, so the restart waits.
	stopAgent()
	awaitExit(t, agentDone, 130, 10*time.Second, "agent")
	k3s.exit(t, second)
	ended := failedAt(second)
	startAgentConnect(t, k3s.connectArgs...)
	k3s.awaitStatus(t, "Restarts: 2", "First readiness recorded: yes")
	third := k3s.awaitSettled(t)
	if waited := third.CreationTimestamp.Sub(ended); third.UID == second.UID || waited < 9*time.Second {
		t.Fatalf("the second failure in a row was restarted after %s", waited)
	}

	// This version answers its readiness check, but its healthy rule fails
	// while the process keeps running.
	unhealthy := strings.Replace(k3sSmokeManifest, "        http: {port: http, path: /}\n",
		"        http: {port: http, path: /}\n      healthy:\n        unhealthy-failures: 2\n        check:\n          http: {port: http, path: /missing}\n          interval: 1s\n", 1)
	k3s.deploy(t, unhealthy)
	k3s.awaitStatus(t, "Restarts: 1", string(state.ProcessUnhealthy))
	k3s.deploy(t, k3sSmokeManifest)
	last := k3s.awaitSettled(t)
	time.Sleep(3 * time.Second)
	if k3s.onlyPod(t).UID != last.UID || strings.Contains(k3s.run(t, "status", k3s.target), "Restarts:") {
		t.Fatal("a working version was restarted")
	}

	// Someone deletes the instance outside Chmura, as a node drain does.
	if err := k3s.client.Pods(k3s.namespace).Delete(ctx, last.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	k3s.awaitStatus(t, "Restarts: 1", "First readiness recorded: yes")
	if k3s.awaitSettled(t).UID == last.UID {
		t.Fatal("the deleted instance was not replaced")
	}
}

// TestAgentLastWorkingVersionOnK3s is an opt-in acceptance test of the version
// that serves while later deploys do not become ready. It needs kubectl to end
// a process.
func TestAgentLastWorkingVersionOnK3s(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	k3s := newK3sInstallation(t, ctx)
	startAgentConnect(t, k3s.connectArgs...)
	k3s.deploy(t, k3sSmokeManifest)
	first := k3s.onlyPod(t)

	// Nothing listens on this port, so the update runs but never becomes ready.
	broken := strings.Replace(k3sSmokeManifest, "number: 80,", "number: 81,", 1)
	broken = strings.Replace(broken, "    health:\n", "    health:\n      startup-timeout: 25s\n", 1)
	args := []string{"deploy", k3s.target, "--file", writeTestFile(t, "chmura.yaml", broken), "--endpoint", k3s.endpoint, "--ca-cert", k3s.cert}
	updated := make(chan int, 1)
	go func() { updated <- cli.ExecuteContext(ctx, args, &bytes.Buffer{}, &bytes.Buffer{}) }()
	pending := k3s.awaitOtherPod(t, first)

	// The serving version fails during the update and comes back beside it.
	k3s.exit(t, first)
	second := k3s.awaitOtherPod(t, first, pending)
	serving := k3s.awaitEarlierVersion(t, "Restarts: 1")
	if !k3s.requireLogs(t, cli.ExitOK, "--revision", serving) || k3s.requireLogs(t, cli.ExitOK) {
		t.Fatal("the logs do not tell the serving version from the one that is not ready")
	}
	if current, err := k3s.client.Pods(k3s.namespace).Get(ctx, pending.Name, metav1.GetOptions{}); err != nil || current.UID != pending.UID {
		t.Fatalf("the restart of the serving version disturbed the update: %v", err)
	}
	awaitExit(t, updated, cli.ExitError, time.Minute, "broken update")
	if k3s.awaitFailedUpdate(t).UID != second.UID {
		t.Fatal("the failed update did not leave the serving version running")
	}
	if !k3s.requireLogs(t, cli.ExitOK, "--revision", serving) {
		t.Fatal("the logs of the serving version are not readable after the failed update")
	}

	// It is still supervised after the update has failed.
	k3s.exit(t, second)
	k3s.awaitEarlierVersion(t, "Restarts: 2")
	third := k3s.awaitFailedUpdate(t)
	if third.UID == second.UID {
		t.Fatal("the serving version was not restarted after the failed update")
	}

	// A version that becomes ready replaces it.
	k3s.deploy(t, k3sSmokeManifest)
	if last := k3s.awaitSettled(t); last.UID == third.UID {
		t.Fatal("the good update did not replace the earlier version")
	}
	if status := k3s.run(t, "status", k3s.target); strings.Contains(status, "Earlier version") {
		t.Fatalf("status still shows a replaced version: %s", status)
	}
	k3s.requireLogs(t, cli.ExitError, "--revision", serving)
}

// TestAgentRenameOnK3s is an opt-in acceptance test of an update that names the
// application differently. It needs kubectl to end a process.
func TestAgentRenameOnK3s(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	k3s := newK3sInstallation(t, ctx)
	startAgentConnect(t, k3s.connectArgs...)
	k3s.deploy(t, k3sSmokeManifest)
	first := k3s.onlyPod(t)

	// Nothing listens on this port, so the new name runs but never becomes ready.
	renamed := strings.Replace(k3sSmokeManifest, "  web:\n", "  site:\n", 1)
	broken := strings.Replace(renamed, "number: 80,", "number: 81,", 1)
	broken = strings.Replace(broken, "    health:\n", "    health:\n      startup-timeout: 25s\n", 1)
	args := []string{"deploy", k3s.target, "--file", writeTestFile(t, "chmura.yaml", broken), "--endpoint", k3s.endpoint, "--ca-cert", k3s.cert}
	updated := make(chan int, 1)
	go func() { updated <- cli.ExecuteContext(ctx, args, &bytes.Buffer{}, &bytes.Buffer{}) }()
	pending := k3s.awaitOtherPod(t, first)

	// The old name fails meanwhile and comes back beside the new one.
	k3s.exit(t, first)
	second := k3s.awaitOtherPod(t, first, pending)
	serving := k3s.awaitEarlierVersion(t, "Restarts: 1")
	if !k3s.requireLogs(t, cli.ExitOK, "--revision", serving) || k3s.requireLogs(t, cli.ExitOK) {
		t.Fatal("the logs do not tell the old name from the new one that is not ready")
	}
	k3s.awaitStatus(t, `slot "web/0"`)
	if current, err := k3s.client.Pods(k3s.namespace).Get(ctx, pending.Name, metav1.GetOptions{}); err != nil || current.UID != pending.UID {
		t.Fatalf("the restart of the old name disturbed the new one: %v", err)
	}
	awaitExit(t, updated, cli.ExitError, time.Minute, "broken rename")
	if k3s.awaitFailedUpdate(t).UID != second.UID {
		t.Fatal("the failed rename did not leave the old name running")
	}

	// It is still supervised after the rename has failed.
	k3s.exit(t, second)
	k3s.awaitEarlierVersion(t, "Restarts: 2")
	previous := k3s.awaitFailedUpdate(t)
	if previous.UID == second.UID {
		t.Fatal("the old name was not restarted after the failed rename")
	}

	// A new name that becomes ready replaces the old one, also on the way back.
	for _, manifest := range []string{renamed, k3sSmokeManifest} {
		id := k3s.deploy(t, manifest)
		current := k3s.awaitSettled(t)
		if current.UID == previous.UID {
			t.Fatal("the renamed application did not replace the earlier one")
		}
		requireReadySmokeDeploy(t, func(args ...string) string { return k3s.run(t, args...) }, k3s.target, id)
		if status := k3s.run(t, "status", k3s.target); strings.Contains(status, "Earlier version") {
			t.Fatalf("status still shows a replaced application: %s", status)
		}
		previous = current
	}

	// The replaced names stay stopped.
	time.Sleep(3 * time.Second)
	if k3s.onlyPod(t).UID != previous.UID {
		t.Fatal("a replaced application came back")
	}
}
