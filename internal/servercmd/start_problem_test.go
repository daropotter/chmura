package servercmd

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/daropotter/chmura/internal/cli"
)

// A version waits before its process starts: a new deploy, a restart of a version
// that worked, and an update beside it. The status tells what holds each of them.
func TestStatusTellsWhyAVersionDoesNotStart(t *testing.T) {
	fixture, runtime := enrollAgent(t), newNodeRuntime(t)
	fixture.stopServer()
	awaitExit(t, fixture.serverDone, 130, 5*time.Second, "first server")
	config, target := writeAgentDeployConfig(t, fixture, runtime, fixture.nodeID)
	arguments := append(slices.Clone(fixture.serveArgs), "--deploy-config", config)
	endpoint, agentAddress, stopServer, serverDone := runAgentListenerServer(t, arguments)
	app := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(app.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	awaitStatus := func(what string, matches func(current, earlier string) bool) {
		t.Helper()
		for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(50 * time.Millisecond) {
			var out, diagnostics bytes.Buffer
			if code := cli.ExecuteContext(ctx, []string{"status", target, "--endpoint", endpoint, "--ca-cert", fixture.serverCert}, &out, &diagnostics); code != cli.ExitOK {
				t.Fatalf("status exited %d: %s", code, diagnostics.String())
			}
			current, earlier, _ := strings.Cut(out.String(), "Earlier version")
			if matches(current, earlier) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: %s", what, out.String())
			}
		}
	}
	deploy := func(version string, output io.Writer) <-chan int {
		manifest := writeTestFile(t, "chmura.yaml", fmt.Sprintf("version: 1\nname: shop\napplications:\n  web:\n    source: {image: ghcr.io/acme/web@sha256:%s}\n    ports:\n      web: {number: %d, protocol: tcp}\n    health:\n      check:\n        tcp: {port: web}\n",
			strings.Repeat(version, 64), app.Listener.Addr().(*net.TCPAddr).Port))
		done := make(chan int, 1)
		go func() {
			done <- cli.ExecuteContext(ctx, []string{"deploy", target, "--endpoint", endpoint, "--ca-cert", fixture.serverCert, "--file", manifest}, output, output)
		}()
		return done
	}
	const missing, crowded = `"image-not-found"`, `"insufficient-capacity"`

	runtime.setShape(func(pod *corev1.Pod) { pod.Status = waitingForImage(pod, "ErrImagePull") })
	var output syncBuffer
	first := deploy("a", &output)
	// With such rare heartbeats only a change can carry a problem in time.
	agent := append(executorArgs(agentAddress, fixture, runtime), "--heartbeat-interval", "1m")
	_, stopAgent, agentDone := startAgentConnect(t, agent...)
	awaitStatus("the status must tell that the image is missing", func(current, _ string) bool {
		return strings.Contains(current, "Process: unobserved") && strings.Contains(current, missing)
	})

	// A new agent cannot look at the instance yet, so it must not end what is known.
	stopAgent()
	awaitExit(t, agentDone, 130, 5*time.Second, "agent")
	runtime.down.Store(true)
	startAgentConnect(t, agent...)
	runtime.awaitAttempt(t)
	awaitStatus("a new agent that knows nothing hides the reason", func(current, _ string) bool { return strings.Contains(current, missing) })
	runtime.down.Store(false)
	runtime.awaitAttempt(t)
	awaitStatus("the agent must confirm the reason", func(current, _ string) bool { return strings.Contains(current, missing) })
	operation := regexp.MustCompile(`op_\w+`).FindString(output.String())
	var inspected bytes.Buffer
	if code := cli.ExecuteContext(ctx, []string{"operation", "inspect", operation, "--endpoint", endpoint, "--ca-cert", fixture.serverCert}, &inspected, io.Discard); code != cli.ExitOK ||
		!strings.Contains(inspected.String(), missing) {
		t.Fatalf("inspect exited %d without the reason: %s", code, inspected.String())
	}
	for deadline := time.Now().Add(5 * time.Second); !strings.Contains(output.String(), missing); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the waiting deploy does not tell the reason: %s", output.String())
		}
	}
	if strings.Contains(output.String(), "no longer reported") {
		t.Fatalf("the restart of the agent looks like the end of the problem: %s", output.String())
	}
	runtime.change(startInstance)
	awaitExit(t, first, cli.ExitOK, 15*time.Second, "deploy")
	awaitStatus("a version that runs has no start problem", func(current, _ string) bool {
		return !strings.Contains(current, "Start problem") && strings.Contains(current, "Process start: recorded")
	})

	// The node has no room for the restart, so the agent creates it again and again.
	runtime.setShape(func(pod *corev1.Pod) {
		if strings.Contains(pod.Spec.Containers[0].Image, strings.Repeat("b", 64)) {
			pod.Status = waitingForImage(pod, "ImagePullBackOff")
			return
		}
		pod.Status = corev1.PodStatus{Phase: corev1.PodFailed, Reason: "OutOfcpu", Message: "Pod was rejected: Node didn't have enough resource: cpu"}
	})
	runtime.crash()
	awaitStatus("the status must tell why the restart waits", func(current, _ string) bool {
		return strings.Contains(current, `Deployment: "succeeded"`) && strings.Contains(current, "Restarts: 1") && strings.Contains(current, crowded)
	})

	deploy("b", io.Discard)
	both := func(current, earlier string) bool {
		return strings.Contains(current, missing) && !strings.Contains(current, crowded) && strings.Contains(earlier, crowded)
	}
	awaitStatus("each version must tell its own reason", both)

	// The server remembers nothing, but the agent tells it again.
	stopServer()
	awaitExit(t, serverDone, 130, 5*time.Second, "server")
	restarted := slices.Clone(arguments)
	restarted[slices.Index(restarted, "--agent-listen")+1] = agentAddress
	endpoint, _, _, _ = runAgentListenerServer(t, restarted)
	awaitStatus("a new server must learn the reasons", both)
}

// Without a node's agent the server runs the deploy itself. Such a deploy has no time
// limit, so the reason is the only sign that it cannot finish.
func TestADeployWithoutAnAgentTellsWhyItDoesNotStart(t *testing.T) {
	fixture, runtime := enrollAgent(t), newNodeRuntime(t)
	fixture.stopServer()
	awaitExit(t, fixture.serverDone, 130, 5*time.Second, "first server")
	config, target := writeAgentDeployConfig(t, fixture, runtime, "")
	endpoint, _, _, _ := runAgentListenerServer(t, append(slices.Clone(fixture.serveArgs), "--deploy-config", config))
	// It accepts connections, but is not ready until then.
	var ready atomic.Bool
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if !ready.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	t.Cleanup(app.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	awaitStatus := func(matches func(string) bool) {
		t.Helper()
		for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(50 * time.Millisecond) {
			var out, diagnostics bytes.Buffer
			if code := cli.ExecuteContext(ctx, []string{"status", target, "--endpoint", endpoint, "--ca-cert", fixture.serverCert}, &out, &diagnostics); code != cli.ExitOK {
				t.Fatalf("status exited %d: %s", code, diagnostics.String())
			}
			if matches(out.String()) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("unexpected status: %s", out.String())
			}
		}
	}
	manifest := writeTestFile(t, "chmura.yaml", fmt.Sprintf("version: 1\nname: shop\napplications:\n  web:\n    source: {image: ghcr.io/acme/web@sha256:%s}\n    ports:\n      web: {number: %d, protocol: http}\n    health:\n      check:\n        http: {port: web, path: /}\n        interval: 50ms\n",
		strings.Repeat("a", 64), app.Listener.Addr().(*net.TCPAddr).Port))
	runtime.setShape(func(pod *corev1.Pod) { pod.Status = waitingForImage(pod, "ErrImagePull") })
	var output syncBuffer
	done := make(chan int, 1)
	go func() {
		done <- cli.ExecuteContext(ctx, []string{"deploy", target, "--endpoint", endpoint, "--ca-cert", fixture.serverCert, "--file", manifest}, &output, &output)
	}()
	awaitStatus(func(status string) bool { return strings.Contains(status, `Start problem: "image-not-found"`) })
	// The node then rejects the instance. Such an instance never starts, so the server
	// has to create a new one when there is room again.
	runtime.setShape(nil)
	runtime.change(func(pod *corev1.Pod) {
		pod.CreationTimestamp = metav1.NewTime(time.Now().Add(-time.Minute))
		pod.Status = corev1.PodStatus{Phase: corev1.PodFailed, Reason: "OutOfcpu"}
	})
	// The new process starts, and the server waits for its readiness.
	awaitStatus(func(status string) bool {
		return strings.Contains(status, "Process start: recorded") && !strings.Contains(status, "Start problem")
	})
	for deadline := time.Now().Add(5 * time.Second); !strings.Contains(output.String(), "no longer reported"); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the deploy still shows a problem that is over: %s", output.String())
		}
	}
	ready.Store(true)
	awaitExit(t, done, cli.ExitOK, 15*time.Second, "deploy")
	if !strings.Contains(output.String(), `"image-not-found"`) {
		t.Fatalf("the deploy did not tell why it waited: %s", output.String())
	}
}

// The node has the image and creates the container, but its start command does not
// exist. Such a deploy fails at once and has no logs, so it must tell the reason.
func TestADeployTellsThatItsContainerDidNotStart(t *testing.T) {
	const said = `exec: "/no-such-command": stat /no-such-command: no such file or directory`
	for _, runner := range []string{"agent", "server"} {
		t.Run(runner, func(t *testing.T) {
			fixture, runtime := enrollAgent(t), newNodeRuntime(t)
			fixture.stopServer()
			awaitExit(t, fixture.serverDone, 130, 5*time.Second, "first server")
			nodeID := ""
			if runner == "agent" {
				nodeID = fixture.nodeID
			}
			config, target := writeAgentDeployConfig(t, fixture, runtime, nodeID)
			var diagnostics syncBuffer
			endpoint, agentAddress, _, _ := runAgentListenerServerWith(t, &diagnostics, append(slices.Clone(fixture.serveArgs), "--deploy-config", config))
			if runner == "agent" {
				startAgentConnectWith(t, &diagnostics, executorArgs(agentAddress, fixture, runtime)...)
			}
			// k3s v1.34 reports it like this, with a start time of zero.
			runtime.setShape(func(pod *corev1.Pod) {
				id := "containerd://" + string(pod.UID)
				pod.Status = corev1.PodStatus{Phase: corev1.PodFailed, ContainerStatuses: []corev1.ContainerStatus{{Name: pod.Spec.Containers[0].Name, ContainerID: id,
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ContainerID: id, Reason: "StartError", ExitCode: 128,
						StartedAt: metav1.Unix(0, 0), FinishedAt: metav1.Now(), Message: "failed to create containerd task: " + said}}}}}
			})
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			run := func(args ...string) (int, string) {
				var output bytes.Buffer
				code := cli.ExecuteContext(ctx, append(args, "--endpoint", endpoint, "--ca-cert", fixture.serverCert), &output, &output)
				return code, output.String()
			}
			manifest := writeTestFile(t, "chmura.yaml", fmt.Sprintf("version: 1\nname: shop\napplications:\n  web:\n    source: {image: ghcr.io/acme/web@sha256:%s}\n    ports:\n      web: {number: 8080, protocol: tcp}\n    health:\n      check:\n        tcp: {port: web}\n", strings.Repeat("a", 64)))
			code, deployed := run("deploy", target, "--file", manifest)
			if code != cli.ExitError || !strings.Contains(deployed, `"runtime-exit"`) || !strings.Contains(deployed, `"container-not-started"`) {
				t.Fatalf("deploy exited %d without the reason: %s", code, deployed)
			}
			if code, out := run("operation", "inspect", regexp.MustCompile(`op_\w+`).FindString(deployed)); code != cli.ExitOK || !strings.Contains(out, `"container-not-started"`) {
				t.Fatalf("inspect exited %d without the reason: %s", code, out)
			}
			if code, out := run("status", target); code != cli.ExitOK || !strings.Contains(out, `"container-not-started"`) || strings.Contains(out, "Process start: recorded") {
				t.Fatalf("status exited %d without the reason, or with a process that never started: %s", code, out)
			}
			// Only the operator of the node sees the runtime's own text.
			if strings.Contains(deployed, "no-such-command") {
				t.Fatalf("the runtime's text reached the user: %s", deployed)
			}
			for deadline := time.Now().Add(5 * time.Second); !strings.Contains(diagnostics.String(), "no such file or directory"); time.Sleep(50 * time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatalf("the output of the %s does not tell what the runtime said: %s", runner, diagnostics.String())
				}
			}
			if !strings.Contains(diagnostics.String(), "did not start") {
				t.Fatalf("the output of the %s looks like that of a deploy that still waits: %s", runner, diagnostics.String())
			}
		})
	}
}
