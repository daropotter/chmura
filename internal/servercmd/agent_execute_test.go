package servercmd

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	kubescheme "k8s.io/client-go/kubernetes/scheme"

	"github.com/daropotter/chmura/internal/agentcmd"
	"github.com/daropotter/chmura/internal/engine/k3s"
	"github.com/daropotter/chmura/internal/server"
	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
)

// nodeRuntime is a Kubernetes API that runs every created pod at once and
// removes a deleted pod after a short shutdown.
type nodeRuntime struct {
	kubeconfig string
	creates    atomic.Int32
	exits      atomic.Bool
	noPatch    atomic.Bool   // the kubeconfig may not patch pods
	noDelete   atomic.Bool   // the kubeconfig may not delete pods
	down       atomic.Bool   // the API answers nothing useful
	attempts   atomic.Int32  // requests to create an instance, which begin each attempt
	noKubelet  atomic.Bool   // nothing acts on an active deadline
	watchFor   time.Duration // the API ends every watch after this time, if set
	clockAhead time.Duration // how far the node's clock is ahead when a process ends
	mu         sync.Mutex
	pods       map[string]*corev1.Pod
	onCreate   func()            // runs before a created pod is returned
	shape      func(*corev1.Pod) // changes a created pod before it is stored
}

func (r *nodeRuntime) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.pods)
}

// images lists the images of all instances in order.
func (r *nodeRuntime) images() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var images []string
	for _, pod := range r.pods {
		images = append(images, pod.Spec.Containers[0].Image)
	}
	slices.Sort(images)
	return images
}

// loseStatus stops every instance without a record of how its process ended,
// as the kubelet does when the container runtime no longer knows the container.
func (r *nodeRuntime) loseStatus() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for name, stored := range r.pods {
		pod := stored.DeepCopy()
		pod.ResourceVersion, pod.Status.Phase = pod.ResourceVersion+"1", corev1.PodFailed
		pod.Status.ContainerStatuses[0].ContainerID = ""
		pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, Reason: "ContainerStatusUnknown"}}
		r.pods[name] = pod
	}
}

// awaitAttempt waits until the agent has finished an attempt that began after now:
// the next one ends before the one after it begins.
func (r *nodeRuntime) awaitAttempt(t *testing.T) {
	t.Helper()
	want := r.attempts.Load() + 3
	for deadline := time.Now().Add(20 * time.Second); r.attempts.Load() < want; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the agent does not try again")
		}
	}
}

// setShape sets how the instances created from now on look.
func (r *nodeRuntime) setShape(shape func(*corev1.Pod)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.shape = shape
}

// change replaces the status that the runtime reports for every instance.
func (r *nodeRuntime) change(status func(*corev1.Pod)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for name, stored := range r.pods {
		pod := stored.DeepCopy()
		pod.ResourceVersion += "1"
		status(pod)
		r.pods[name] = pod
	}
}

// running lists the images of the instances whose process runs.
func (r *nodeRuntime) running() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var images []string
	for _, pod := range r.pods {
		if len(pod.Status.ContainerStatuses) == 1 && pod.Status.ContainerStatuses[0].State.Running != nil && pod.DeletionTimestamp == nil {
			images = append(images, pod.Spec.Containers[0].Image)
		}
	}
	slices.Sort(images)
	return images
}

// crash ends the process of every running instance, or only of one image.
func (r *nodeRuntime) crash(image ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for name, stored := range r.pods {
		if len(image) > 0 && !slices.Contains(image, stored.Spec.Containers[0].Image) {
			continue
		}
		pod := stored.DeepCopy()
		container := &pod.Status.ContainerStatuses[0]
		if container.State.Running == nil {
			continue
		}
		pod.ResourceVersion, pod.Status.Phase = pod.ResourceVersion+"1", corev1.PodFailed
		container.State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ContainerID: container.ContainerID,
			StartedAt: container.State.Running.StartedAt, FinishedAt: metav1.NewTime(time.Now().Add(r.clockAhead)), ExitCode: 1, Reason: "Error"}}
		r.pods[name] = pod
	}
}

// reachDeadline stops an instance as the kubelet does when its active deadline
// has passed: the instance and its logs stay.
func (r *nodeRuntime) reachDeadline(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.pods[name] == nil || r.noKubelet.Load() {
		return
	}
	pod := r.pods[name].DeepCopy()
	pod.ResourceVersion, pod.Status.Phase, pod.Status.Reason = pod.ResourceVersion+"1", corev1.PodFailed, "DeadlineExceeded"
	if container := &pod.Status.ContainerStatuses[0]; container.State.Running != nil {
		container.State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ContainerID: container.ContainerID,
			StartedAt: container.State.Running.StartedAt, FinishedAt: metav1.Now(), Reason: "Completed"}}
	}
	r.pods[name] = pod
}

func (r *nodeRuntime) forgetAll() {
	r.mu.Lock()
	defer r.mu.Unlock()
	clear(r.pods)
}

func newNodeRuntime(t *testing.T) *nodeRuntime {
	t.Helper()
	runtime := &nodeRuntime{pods: make(map[string]*corev1.Pod)}
	fail := func(w http.ResponseWriter, code int, reason metav1.StatusReason, details *metav1.StatusDetails) {
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(metav1.Status{TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"},
			Status: metav1.StatusFailure, Code: int32(code), Reason: reason, Details: details})
	}
	api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		runtime.mu.Lock()
		stored := runtime.pods[path.Base(r.URL.Path)].DeepCopy()
		runtime.mu.Unlock()
		if r.Method == http.MethodPost {
			defer runtime.attempts.Add(1)
		}
		switch {
		case runtime.down.Load():
			fail(w, http.StatusServiceUnavailable, metav1.StatusReasonServiceUnavailable, nil)
		case r.Method == http.MethodDelete && runtime.noDelete.Load():
			fail(w, http.StatusForbidden, metav1.StatusReasonForbidden, nil)
		case r.Method == http.MethodPost:
			body, err := io.ReadAll(r.Body)
			var pod corev1.Pod
			if err == nil {
				_, _, err = kubescheme.Codecs.UniversalDeserializer().Decode(body, nil, &pod)
			}
			if err != nil {
				t.Errorf("invalid pod: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			runtime.mu.Lock()
			existing := runtime.pods[pod.Name]
			runtime.mu.Unlock()
			if existing != nil {
				fail(w, http.StatusConflict, metav1.StatusReasonAlreadyExists, nil)
				return
			}
			pod.UID, pod.ResourceVersion = types.UID(fmt.Sprintf("pod-uid-%d", runtime.creates.Add(1))), "1"
			started := metav1.Now()
			container := corev1.ContainerStatus{Name: pod.Spec.Containers[0].Name, ContainerID: "containerd://" + string(pod.UID),
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: started}}}
			pod.Status = corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "127.0.0.1"}
			if runtime.exits.Load() {
				pod.Status.Phase = corev1.PodFailed
				container.State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ContainerID: container.ContainerID,
					StartedAt: started, FinishedAt: started, ExitCode: 1, Reason: "Error"}}
			}
			pod.Status.ContainerStatuses, pod.CreationTimestamp = []corev1.ContainerStatus{container}, started
			runtime.mu.Lock()
			if runtime.shape != nil {
				runtime.shape(&pod)
			}
			runtime.pods[pod.Name] = pod.DeepCopy()
			runtime.mu.Unlock()
			if runtime.onCreate != nil {
				runtime.onCreate()
			}
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(&pod)
		case r.URL.Query().Get("watch") == "true":
			w.(http.Flusher).Flush()
			name, seen := strings.TrimPrefix(r.URL.Query().Get("fieldSelector"), "metadata.name="), r.URL.Query().Get("resourceVersion")
			var last *corev1.Pod
			began := time.Now()
			for r.Context().Err() == nil && (runtime.watchFor == 0 || time.Since(began) < runtime.watchFor) {
				runtime.mu.Lock()
				pod := runtime.pods[name].DeepCopy()
				runtime.mu.Unlock()
				if pod == nil && last != nil {
					_ = json.NewEncoder(w).Encode(map[string]any{"type": "DELETED", "object": last})
					return
				}
				last = pod
				if pod != nil && pod.ResourceVersion != seen {
					seen = pod.ResourceVersion
					_ = json.NewEncoder(w).Encode(map[string]any{"type": "MODIFIED", "object": pod})
					w.(http.Flusher).Flush()
				}
				time.Sleep(20 * time.Millisecond)
			}
		case r.Method == http.MethodGet && path.Base(r.URL.Path) == "log":
			runtime.mu.Lock()
			pod := runtime.pods[path.Base(path.Dir(r.URL.Path))].DeepCopy()
			runtime.mu.Unlock()
			if pod == nil {
				fail(w, http.StatusNotFound, metav1.StatusReasonNotFound, nil)
				return
			}
			w.Header().Set("Content-Type", "text/plain")
			fmt.Fprintf(w, "started %s\n", pod.Spec.Containers[0].Image)
		case r.Method == http.MethodGet && stored != nil:
			_ = json.NewEncoder(w).Encode(stored)
		case r.Method == http.MethodGet || r.Method == http.MethodDelete && stored == nil:
			fail(w, http.StatusNotFound, metav1.StatusReasonNotFound, &metav1.StatusDetails{Name: path.Base(r.URL.Path), Kind: "pods"})
		case r.Method == http.MethodPatch && runtime.noPatch.Load():
			fail(w, http.StatusForbidden, metav1.StatusReasonForbidden, nil)
		case r.Method == http.MethodPatch && stored != nil:
			var patch corev1.Pod
			if err := json.NewDecoder(r.Body).Decode(&patch); err != nil || patch.UID != stored.UID || patch.ResourceVersion == "" ||
				patch.Spec.ActiveDeadlineSeconds == nil || *patch.Spec.ActiveDeadlineSeconds < 1 {
				t.Errorf("unexpected pod patch: %+v, %v", patch, err)
			}
			if patch.ResourceVersion != stored.ResourceVersion {
				fail(w, http.StatusConflict, metav1.StatusReasonConflict, nil)
				return
			}
			stored.ResourceVersion, stored.Spec.ActiveDeadlineSeconds = stored.ResourceVersion+"1", patch.Spec.ActiveDeadlineSeconds
			runtime.mu.Lock()
			runtime.pods[stored.Name] = stored
			runtime.mu.Unlock()
			time.AfterFunc(200*time.Millisecond, func() { runtime.reachDeadline(stored.Name) })
			_ = json.NewEncoder(w).Encode(stored)
		case r.Method == http.MethodDelete:
			var options metav1.DeleteOptions
			body, err := io.ReadAll(r.Body)
			if err == nil {
				_, _, err = kubescheme.Codecs.UniversalDeserializer().Decode(body, nil, &options)
			}
			if err != nil || options.Preconditions == nil ||
				options.Preconditions.UID == nil || *options.Preconditions.UID != stored.UID {
				t.Errorf("pod was deleted without naming its UID: %+v, %v", options, err)
			}
			now := metav1.Now()
			stored.DeletionTimestamp = &now
			runtime.mu.Lock()
			runtime.pods[stored.Name] = stored
			runtime.mu.Unlock()
			time.AfterFunc(200*time.Millisecond, func() {
				runtime.mu.Lock()
				defer runtime.mu.Unlock()
				delete(runtime.pods, stored.Name)
			})
			_ = json.NewEncoder(w).Encode(stored)
		default:
			t.Errorf("unexpected runtime request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(api.Close)
	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: api.Certificate().Raw})
	runtime.kubeconfig = filepath.Join(t.TempDir(), "kubeconfig")
	content := fmt.Sprintf("apiVersion: v1\nkind: Config\ncurrent-context: test\nclusters:\n- name: test\n  cluster:\n    server: %s\n    certificate-authority-data: %s\ncontexts:\n- name: test\n  context: {cluster: test, user: test}\nusers:\n- name: test\n  user: {}\n",
		api.URL, base64.StdEncoding.EncodeToString(cert))
	if err := os.WriteFile(runtime.kubeconfig, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return runtime
}

// assignedDeploy is a started deploy of one web application, assigned to the
// enrolled node. The application answers its readiness check once ready is set.
type assignedDeploy struct {
	store     *sqlite.Store
	projectID string
	operation string
	ready     atomic.Bool
	passed    atomic.Int32 // readiness checks answered while ready
	wedged    atomic.Bool  // the healthy check fails while the process runs
}

func assignDeploy(t *testing.T, fixture enrolledAgentFixture) *assignedDeploy {
	t.Helper()
	ctx := context.Background()
	deploy := &assignedDeploy{}
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthy" {
			if deploy.wedged.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
			return
		}
		if !deploy.ready.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		deploy.passed.Add(1)
	}))
	t.Cleanup(app.Close)
	store, err := sqlite.Open(ctx, fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	space, _, err := store.CreateSpace(ctx, state.CreateSpaceRequest{Name: "production", ClusterID: fixture.declaration.ClusterID, IdempotencyKey: "space"})
	if err != nil {
		t.Fatal(err)
	}
	project, _, err := store.CreateProject(ctx, state.CreateProjectRequest{Name: "shop", SpaceID: space.ID, IdempotencyKey: "project"})
	if err != nil {
		t.Fatal(err)
	}
	image := "ghcr.io/acme/web@sha256:" + strings.Repeat("a", 64)
	manifest := fmt.Appendf(nil, "version: 1\nname: shop\napplications:\n  web:\n    source: {image: %s}\n    ports:\n      web: {number: %d, protocol: http}\n    health:\n      check:\n        http: {port: web, path: /ready}\n        interval: 50ms\n      healthy:\n        unhealthy-failures: 2\n        check:\n          http: {port: web, path: /healthy}\n          interval: 50ms\n",
		image, app.Listener.Addr().(*net.TCPAddr).Port)
	accepted, _, err := server.SubmitDeploy(ctx, store, server.DeploySubmission{SpaceID: space.ID, ProjectID: project.ID, IdempotencyKey: "deploy", Manifest: manifest})
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := server.PrepareDeploy(ctx, store, accepted.Operation.ID)
	if err != nil {
		t.Fatal(err)
	}
	running, _, err := server.StartPreparedDeploy(ctx, store, prepared, "start")
	if err != nil {
		t.Fatal(err)
	}
	intent, err := k3s.EncodeDeployGenerationIntent(running.ID, k3s.InstanceRequest{Namespace: "shop-runtime", Plan: prepared.Plan,
		ResolvedImage: image, NodeName: "node-a", CPUMilli: 100, MemoryBytes: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.AdmitDeployGeneration(ctx, state.DeployGenerationRequest{SpaceID: space.ID, RevisionID: accepted.Selection.RevisionID,
		RevisionVersion: accepted.Selection.Version, OperationVersion: running.Version, Generation: state.GenerationRequest{Scope: project.ID,
			SlotID: "web/0", ID: running.ID, OperationID: running.ID, IdempotencyKey: "admit", Intent: intent}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.AssignGeneration(ctx, state.AssignGenerationRequest{NodeID: fixture.nodeID, Scope: project.ID, SlotID: "web/0", GenerationID: running.ID}); err != nil {
		t.Fatal(err)
	}
	deploy.store, deploy.projectID, deploy.operation = store, project.ID, running.ID
	return deploy
}

func (d *assignedDeploy) await(t *testing.T, want state.OperationStatus) state.Operation {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		operation, err := d.store.Get(context.Background(), d.projectID, d.operation)
		if err != nil {
			t.Fatal(err)
		}
		if operation.Status == want {
			return operation
		}
		if operation.Status != state.OperationRunning || time.Now().After(deadline) {
			t.Fatalf("deploy is %s, want %s: %s", operation.Status, want, operation.Result)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func executorArgs(address string, fixture enrolledAgentFixture, runtime *nodeRuntime) []string {
	return append([]string{"--address", address, "--ca-cert", fixture.serverCert, "--identity-dir", fixture.identityDir,
		"--kubeconfig", runtime.kubeconfig}, fastReconnect...)
}

func TestAgentRunsItsAssignedDeployOnce(t *testing.T) {
	fixture, runtime := enrollAgent(t), newNodeRuntime(t)
	deploy := assignDeploy(t, fixture)
	deploy.ready.Store(true)
	_, stop, done := startAgentConnect(t, executorArgs(fixture.agentAddress, fixture, runtime)...)
	finished := deploy.await(t, state.OperationSucceeded)
	stop()
	awaitExit(t, done, 130, 5*time.Second, "canceled agent")

	// The process is gone and the application is broken. A restarted agent must neither repeat nor revise a finished deploy.
	runtime.forgetAll()
	deploy.ready.Store(false)
	_, _, done = startAgentConnect(t, executorArgs(fixture.agentAddress, fixture, runtime)...)
	stillRunning(t, done, 1500*time.Millisecond, "restarted agent")
	if creates := runtime.creates.Load(); creates != 1 {
		t.Fatalf("agents created %d instances, want 1", creates)
	}
	if again := deploy.await(t, state.OperationSucceeded); again.Version != finished.Version {
		t.Fatalf("restarted agent changed the deploy from version %d to %d", finished.Version, again.Version)
	}
}

func TestAgentReportsAStartupFailure(t *testing.T) {
	fixture, runtime := enrollAgent(t), newNodeRuntime(t)
	runtime.exits.Store(true)
	deploy := assignDeploy(t, fixture)
	startAgentConnect(t, executorArgs(fixture.agentAddress, fixture, runtime)...)
	if operation := deploy.await(t, state.OperationFailed); !strings.Contains(string(operation.Result), string(state.ProcessExited)) {
		t.Fatalf("failed deploy does not name its cause: %s", operation.Result)
	}
}

func TestDeployFailsWhenItsInstanceIsLostDuringStartup(t *testing.T) {
	fixture, runtime := enrollAgent(t), newNodeRuntime(t)
	deploy := assignDeploy(t, fixture)
	startAgentConnect(t, executorArgs(fixture.agentAddress, fixture, runtime)...)
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if _, err := deploy.store.GetProcess(context.Background(), deploy.projectID, "web/0", deploy.operation); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the agent did not report the process")
		}
	}
	runtime.forgetAll()
	if operation := deploy.await(t, state.OperationFailed); !strings.Contains(string(operation.Result), string(state.InstanceLost)) {
		t.Fatalf("failed deploy does not name its cause: %s", operation.Result)
	}
	if creates := runtime.creates.Load(); creates != 1 {
		t.Fatalf("the agent created %d instances for one deploy", creates)
	}
}

// The kubelet rejects an instance when the node has no room for it. Such an
// instance never starts, also when the node has room again.
func TestAgentReplacesARejectedInstance(t *testing.T) {
	fixture, runtime := enrollAgent(t), newNodeRuntime(t)
	runtime.shape = func(pod *corev1.Pod) {
		if runtime.creates.Load() == 1 {
			pod.CreationTimestamp = metav1.NewTime(time.Now().Add(-time.Minute))
			pod.Status = corev1.PodStatus{Phase: corev1.PodFailed, Reason: "OutOfcpu"}
		}
	}
	deploy := assignDeploy(t, fixture)
	deploy.ready.Store(true)
	startAgentConnect(t, executorArgs(fixture.agentAddress, fixture, runtime)...)
	deploy.await(t, state.OperationSucceeded)
	if creates := runtime.creates.Load(); creates != 2 {
		t.Fatalf("the agent created %d instances, want 2", creates)
	}
}

// The registry has no such image at first, and the node words each attempt
// differently.
func TestAgentTellsOnceWhyAnApplicationDoesNotStart(t *testing.T) {
	fixture, runtime := enrollAgent(t), newNodeRuntime(t)
	runtime.shape = func(pod *corev1.Pod) { pod.Status = waitingForImage(pod, "ErrImagePull") }
	deploy := assignDeploy(t, fixture)
	deploy.ready.Store(true)
	var diagnostics syncBuffer
	lines, _, _ := startAgentConnectWith(t, &diagnostics, executorArgs(fixture.agentAddress, fixture, runtime)...)
	awaitConnected(t, lines)
	runtime.awaitAttempt(t)
	for _, change := range []func(*corev1.Pod){
		func(pod *corev1.Pod) { pod.Status = waitingForImage(pod, "ImagePullBackOff") },
		// The runtime has no status for a moment, as between two instances.
		func(pod *corev1.Pod) { pod.Status = corev1.PodStatus{Phase: corev1.PodPending} },
		func(pod *corev1.Pod) { pod.Status = waitingForImage(pod, "ErrImagePull") },
	} {
		runtime.change(change)
		runtime.awaitAttempt(t)
	}
	output := diagnostics.String()
	if strings.Count(output, string(state.ImageNotFound)) != 1 || !strings.Contains(output, "failed to resolve reference") {
		t.Fatalf("the agent must tell the reason and its detail once:\n%s", output)
	}
	if strings.Count(output, "is retrying") != 1 {
		t.Fatalf("a look that proved nothing hides the known reason:\n%s", output)
	}

	// Each outage is told, and so is what still holds after it.
	for outage := 1; outage <= 2; outage++ {
		runtime.down.Store(true)
		runtime.awaitAttempt(t)
		runtime.down.Store(false)
		runtime.awaitAttempt(t)
		output = strings.TrimSpace(diagnostics.String())
		if last := output[strings.LastIndex(output, "\n")+1:]; strings.Count(output, "create instance") != outage || !strings.Contains(last, string(state.ImageNotFound)) {
			t.Fatalf("outage %d and its end are not told:\n%s", outage, output)
		}
	}
	runtime.change(startInstance)
	deploy.await(t, state.OperationSucceeded)
}

// A rejected instance never starts, so the agent has to remove it. That it cannot
// must not hide behind the reason of the rejection.
func TestAgentTellsThatItCannotReplaceARejectedInstance(t *testing.T) {
	fixture, runtime := enrollAgent(t), newNodeRuntime(t)
	runtime.noDelete.Store(true)
	runtime.shape = func(pod *corev1.Pod) {
		pod.CreationTimestamp = metav1.NewTime(time.Now().Add(-time.Minute))
		pod.Status = corev1.PodStatus{Phase: corev1.PodFailed, Reason: "OutOfcpu"}
	}
	assignDeploy(t, fixture)
	var diagnostics syncBuffer
	lines, _, _ := startAgentConnectWith(t, &diagnostics, executorArgs(fixture.agentAddress, fixture, runtime)...)
	awaitConnected(t, lines)
	runtime.awaitAttempt(t)
	runtime.awaitAttempt(t)
	output := diagnostics.String()
	if !strings.Contains(output, string(state.InsufficientCapacity)) || strings.Count(output, "retire instance") != 1 {
		t.Fatalf("the agent must tell once why the instance stays:\n%s", output)
	}
}

func waitingForImage(pod *corev1.Pod, reason string) corev1.PodStatus {
	image := pod.Spec.Containers[0].Image
	message := fmt.Sprintf("rpc error: code = NotFound desc = failed to pull and unpack image %q: failed to resolve reference %q: %s: not found", image, image, image)
	if reason == "ImagePullBackOff" {
		message = fmt.Sprintf("Back-off pulling image %q: ErrImagePull: %s", image, message)
	}
	return corev1.PodStatus{Phase: corev1.PodPending, ContainerStatuses: []corev1.ContainerStatus{{Name: pod.Spec.Containers[0].Name,
		State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason, Message: message}}}}}
}

// startInstance lets the process of an instance that waited run.
func startInstance(pod *corev1.Pod) {
	pod.Status = corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "127.0.0.1", ContainerStatuses: []corev1.ContainerStatus{{Name: pod.Spec.Containers[0].Name,
		ContainerID: "containerd://" + string(pod.UID), State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}}}}}
}

func TestAgentKeepsWorkingWhileDisconnected(t *testing.T) {
	fixture, runtime := enrollAgent(t), newNodeRuntime(t)
	deploy := assignDeploy(t, fixture)
	deploy.ready.Store(true)
	proxy := newFaultProxy(t, fixture.agentAddress)
	// The connection is lost before the server can hear about the process.
	runtime.onCreate = proxy.cut
	lines, _, done := startAgentConnectLines(t, executorArgs(proxy.address, fixture, runtime)...)
	awaitConnected(t, lines)
	for deadline := time.Now().Add(10 * time.Second); deploy.passed.Load() == 0; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("a disconnected agent did not check readiness, so its startup deadline passes unobserved")
		}
	}
	if _, err := deploy.store.GetProcess(context.Background(), deploy.projectID, "web/0", deploy.operation); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("the server heard about the process while disconnected: %v", err)
	}
	stillRunning(t, done, time.Second, "disconnected agent")
	// Only the readiness that the agent saw while disconnected can complete the deploy now.
	deploy.ready.Store(false)
	proxy.mode.Store(proxyForward)
	awaitConnected(t, lines)
	deploy.await(t, state.OperationSucceeded)
	if creates := runtime.creates.Load(); creates != 1 {
		t.Fatalf("agent created %d instances, want 1", creates)
	}
}

func TestAgentContinuesUnfinishedWorkAfterARestart(t *testing.T) {
	fixture, runtime := enrollAgent(t), newNodeRuntime(t)
	deploy := assignDeploy(t, fixture)
	_, stop, done := startAgentConnect(t, executorArgs(fixture.agentAddress, fixture, runtime)...)
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if _, err := deploy.store.GetProcess(context.Background(), deploy.projectID, "web/0", deploy.operation); err == nil {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("agent did not report the process: %v", err)
		}
	}
	stop()
	awaitExit(t, done, 130, 5*time.Second, "canceled agent")
	deploy.ready.Store(true)
	startAgentConnect(t, executorArgs(fixture.agentAddress, fixture, runtime)...)
	deploy.await(t, state.OperationSucceeded)
	if creates := runtime.creates.Load(); creates != 1 {
		t.Fatalf("agents created %d instances, want 1", creates)
	}
}

// The startup deadline passes while no agent watches. The next agent checks the
// process before it decides.
func TestAgentChecksAProcessWhoseStartupDeadlinePassedUnwatched(t *testing.T) {
	for _, mode := range []struct {
		name  string
		ready bool
		want  state.OperationStatus
	}{{"working", true, state.OperationSucceeded}, {"broken", false, state.OperationFailed}} {
		t.Run(mode.name, func(t *testing.T) {
			fixture, runtime := enrollAgent(t), newNodeRuntime(t)
			// Three seconds are left of the default startup-timeout.
			runtime.shape = func(pod *corev1.Pod) {
				pod.Status.ContainerStatuses[0].State.Running.StartedAt = metav1.NewTime(time.Now().Add(3*time.Second - 2*time.Minute))
			}
			deploy := assignDeploy(t, fixture)
			_, stop, done := startAgentConnect(t, executorArgs(fixture.agentAddress, fixture, runtime)...)
			var process state.Process
			for deadline := time.Now().Add(2 * time.Second); ; time.Sleep(20 * time.Millisecond) {
				var err error
				if process, err = deploy.store.GetProcess(context.Background(), deploy.projectID, "web/0", deploy.operation); err == nil {
					break
				} else if time.Now().After(deadline) {
					t.Fatalf("agent did not report the process: %v", err)
				}
			}
			stop()
			awaitExit(t, done, 130, 5*time.Second, "canceled agent")
			deploy.ready.Store(mode.ready)
			time.Sleep(time.Until(process.StartedAt.Add(2*time.Minute + 100*time.Millisecond)))
			startAgentConnect(t, executorArgs(fixture.agentAddress, fixture, runtime)...)
			operation := deploy.await(t, mode.want)
			if !mode.ready && !strings.Contains(string(operation.Result), string(state.ProcessStartupTimeout)) {
				t.Fatalf("failed deploy does not name its cause: %s", operation.Result)
			}
			if creates := runtime.creates.Load(); creates != 1 {
				t.Fatalf("agents created %d instances, want 1", creates)
			}
		})
	}
}

// A lost watch starts the checks again, but not the time that they may take.
func TestLostWatchesDoNotKeepABrokenApplicationRunning(t *testing.T) {
	// The checks may take 4.1 seconds. The agent watches again after one second,
	// so most of the time passes between the short watches.
	for _, watchFor := range []time.Duration{1500 * time.Millisecond, 200 * time.Millisecond} {
		t.Run(watchFor.String(), func(t *testing.T) {
			fixture, runtime := enrollAgent(t), newNodeRuntime(t)
			runtime.watchFor = watchFor
			runtime.shape = func(pod *corev1.Pod) {
				pod.Status.ContainerStatuses[0].State.Running.StartedAt = metav1.NewTime(time.Now().Add(-3 * time.Minute))
			}
			deploy := assignDeploy(t, fixture)
			startAgentConnect(t, executorArgs(fixture.agentAddress, fixture, runtime)...)
			if operation := deploy.await(t, state.OperationFailed); !strings.Contains(string(operation.Result), string(state.ProcessStartupTimeout)) {
				t.Fatalf("failed deploy does not name its cause: %s", operation.Result)
			}
		})
	}
}

func TestAgentWithoutRuntimeAccessSaysThatWorkIsWaiting(t *testing.T) {
	fixture := enrollAgent(t)
	assignDeploy(t, fixture)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var out, diagnostics bytes.Buffer
	args := []string{"connect", "--address", fixture.agentAddress, "--ca-cert", fixture.serverCert, "--identity-dir", fixture.identityDir}
	agentcmd.Execute(ctx, args, &out, &diagnostics)
	if !strings.Contains(diagnostics.String(), "--kubeconfig") {
		t.Fatalf("agent did not explain why its work is not running: %q", diagnostics.String())
	}
	diagnostics.Reset()
	if code := agentcmd.Execute(context.Background(), append(args, "--kubeconfig", filepath.Join(t.TempDir(), "missing")), &out, &diagnostics); code != 2 {
		t.Fatalf("missing kubeconfig exited %d, want 2: %s", code, diagnostics.String())
	}
}

// replaceVersion admits a newer generation of the web slot and returns a
// function that records its first readiness.
func (d *assignedDeploy) replaceVersion(t *testing.T) (becomeReady func()) {
	t.Helper()
	ctx := context.Background()
	op, _, err := d.store.Accept(ctx, state.Submission{Scope: d.projectID, IdempotencyKey: "next", Kind: "restart", Intent: []byte("{}")})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := d.store.Update(ctx, state.OperationUpdate{Scope: d.projectID, OperationID: op.ID, IdempotencyKey: "start",
		ExpectedVersion: op.Version, Status: state.OperationRunning}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := d.store.AdmitGeneration(ctx, state.GenerationRequest{Scope: d.projectID, SlotID: "web/0", ID: "next",
		OperationID: op.ID, IdempotencyKey: "next", ExpectedVersion: 1, Intent: []byte("next")}); err != nil {
		t.Fatal(err)
	}
	return func() {
		t.Helper()
		if _, _, err := d.store.RecordProcess(ctx, state.ProcessObservation{Scope: d.projectID, SlotID: "web/0", GenerationID: "next",
			IdempotencyKey: "ready", Identity: []byte("next"), StartedAt: time.Now().UTC(), EverReady: true}); err != nil {
			t.Fatal(err)
		}
	}
}

func (d *assignedDeploy) awaitNoRetirements(t *testing.T, nodeID string) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		retirements, err := d.store.ListNodeRetirements(context.Background(), nodeID)
		if err != nil {
			t.Fatal(err)
		}
		if len(retirements) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the agent did not report %d stopped versions", len(retirements))
		}
	}
}

func TestAgentStopsAReplacedVersionOnlyAfterItsSuccessorIsReady(t *testing.T) {
	fixture, runtime := enrollAgent(t), newNodeRuntime(t)
	deploy := assignDeploy(t, fixture)
	deploy.ready.Store(true)
	_, stop, done := startAgentConnect(t, executorArgs(fixture.agentAddress, fixture, runtime)...)
	deploy.await(t, state.OperationSucceeded)
	becomeReady := deploy.replaceVersion(t)
	stillRunning(t, done, 2*time.Second, "agent during an update")
	if runtime.count() != 1 {
		t.Fatal("the agent stopped the serving version before its successor was ready")
	}
	// The agent may be down when the successor becomes ready.
	stop()
	awaitExit(t, done, 130, 5*time.Second, "canceled agent")
	becomeReady()
	startAgentConnect(t, executorArgs(fixture.agentAddress, fixture, runtime)...)
	deploy.awaitNoRetirements(t, fixture.nodeID)
	if left := runtime.count(); left != 0 {
		t.Fatalf("the agent reported a stopped version, but %d instances are left", left)
	}
}

func TestAgentStopsAVersionThatNeverReportedItsProcess(t *testing.T) {
	fixture, runtime := enrollAgent(t), newNodeRuntime(t)
	deploy := assignDeploy(t, fixture)
	proxy := newFaultProxy(t, fixture.agentAddress)
	runtime.onCreate = proxy.cut
	lines, _, _ := startAgentConnectLines(t, executorArgs(proxy.address, fixture, runtime)...)
	awaitConnected(t, lines)
	for deadline := time.Now().Add(10 * time.Second); runtime.count() == 0; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the agent created no instance")
		}
	}
	deploy.replaceVersion(t)
	proxy.mode.Store(proxyForward)
	awaitConnected(t, lines)
	deploy.awaitNoRetirements(t, fixture.nodeID)
	if left := runtime.count(); left != 0 {
		t.Fatalf("an instance unknown to the server was left running: %d", left)
	}
}

func TestAgentReportsAFailureAfterReadiness(t *testing.T) {
	for _, test := range []struct {
		name  string
		fail  func(*nodeRuntime, *assignedDeploy)
		away  bool // the agent is down when the process fails
		cause state.ProcessTerminalCause
	}{
		{"exit", func(runtime *nodeRuntime, _ *assignedDeploy) { runtime.crash() }, false, state.ProcessExited},
		{"exit while the agent is down", func(runtime *nodeRuntime, _ *assignedDeploy) { runtime.crash() }, true, state.ProcessExited},
		{"deleted instance", func(runtime *nodeRuntime, _ *assignedDeploy) { runtime.forgetAll() }, false, state.InstanceLost},
		{"instance deleted while the agent is down", func(runtime *nodeRuntime, _ *assignedDeploy) { runtime.forgetAll() }, true, state.InstanceLost},
		{"unknown end", func(runtime *nodeRuntime, _ *assignedDeploy) { runtime.loseStatus() }, false, state.InstanceLost},
		{"failed healthy rule", func(_ *nodeRuntime, deploy *assignedDeploy) { deploy.wedged.Store(true) }, false, state.ProcessUnhealthy},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			fixture, runtime := enrollAgent(t), newNodeRuntime(t)
			deploy := assignDeploy(t, fixture)
			deploy.ready.Store(true)
			_, stop, done := startAgentConnect(t, executorArgs(fixture.agentAddress, fixture, runtime)...)
			finished := deploy.await(t, state.OperationSucceeded)
			stillRunning(t, done, 500*time.Millisecond, "supervising agent")
			if process, err := deploy.store.GetProcess(ctx, deploy.projectID, "web/0", deploy.operation); err != nil || process.Terminal != nil {
				t.Fatalf("a working process was reported as failed: %+v, %v", process.Terminal, err)
			}
			if test.away {
				stop()
				awaitExit(t, done, 130, 5*time.Second, "canceled agent")
			}
			test.fail(runtime, deploy)
			if test.away {
				startAgentConnect(t, executorArgs(fixture.agentAddress, fixture, runtime)...)
			}
			for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
				process, err := deploy.store.GetProcess(ctx, deploy.projectID, "web/0", deploy.operation)
				if err != nil {
					t.Fatal(err)
				}
				if process.Terminal != nil {
					if process.Terminal.Cause != test.cause || !process.EverReady {
						t.Fatalf("the failure was recorded as %+v, want %s after readiness", process.Terminal, test.cause)
					}
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("the agent did not report that the process failed")
				}
			}
			if again := deploy.await(t, state.OperationSucceeded); again.Version != finished.Version {
				t.Fatal("a later failure changed the finished deploy")
			}
		})
	}
}
