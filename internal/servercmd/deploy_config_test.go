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
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/apiclient"
	"github.com/daropotter/chmura/internal/cli"
	"github.com/daropotter/chmura/internal/identity"
	"github.com/daropotter/chmura/internal/server"
	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubescheme "k8s.io/client-go/kubernetes/scheme"
)

func TestCommandRunsConfiguredSingleProjectDeploys(t *testing.T) {
	for _, step := range []struct {
		name        string
		exitStartup bool
		preflight   string
	}{
		{name: "ready"},
		{name: "startup exit", exitStartup: true},
		{name: "image needs digest", preflight: "image-digest-required"},
		{name: "unsupported readiness", preflight: "unsupported-plan"},
	} {
		t.Run(step.name, func(t *testing.T) { exerciseConfiguredDeploy(t, step.exitStartup, step.preflight) })
	}
}

func exerciseConfiguredDeploy(t *testing.T, exitStartup bool, preflight string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	dir := t.TempDir()
	path := filepath.Join(dir, "state.db")
	store, err := sqlite.Open(ctx, path)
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
	cluster, _, err := store.CreateCluster(ctx, state.CreateClusterRequest{Name: "home", IdempotencyKey: "cluster"})
	if err != nil {
		t.Fatal(err)
	}
	space, _, err := store.CreateSpace(ctx, state.CreateSpaceRequest{Name: "test", ClusterID: cluster.ID, IdempotencyKey: "space"})
	if err != nil {
		t.Fatal(err)
	}
	var probes atomic.Int32
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ready" {
			t.Errorf("unexpected readiness path: %q", r.URL.Path)
		}
		probes.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer app.Close()
	port := app.Listener.Addr().(*net.TCPAddr).Port
	image := "ghcr.io/acme/web@sha256:" + strings.Repeat("a", 64)
	if preflight == "image-digest-required" {
		image = "ghcr.io/acme/web:v1"
	}
	register := func(name string) state.Project {
		t.Helper()
		project, _, err := store.CreateProject(ctx, state.CreateProjectRequest{Name: name, SpaceID: space.ID, IdempotencyKey: name})
		if err != nil {
			t.Fatal(err)
		}
		return project
	}
	manifest := func(name string) []byte {
		content := fmt.Appendf(nil, "version: 1\nname: %s\napplications:\n  web:\n    source: {image: %s}\n    ports:\n      web: {number: %d, protocol: http}\n", name, image, port)
		if preflight != "unsupported-plan" {
			content = append(content, "    health:\n      check:\n        http: {port: web, path: /ready}\n"...)
		}
		return content
	}
	project, otherProject := register("shop"), register("other")
	manifestPath := filepath.Join(dir, "chmura.yaml")
	if err := os.WriteFile(manifestPath, manifest(project.Name), 0o600); err != nil {
		t.Fatal(err)
	}
	other, _, err := server.SubmitDeploy(ctx, store, server.DeploySubmission{
		SpaceID: space.ID, ProjectID: otherProject.ID, IdempotencyKey: "deploy", Manifest: manifest(otherProject.Name),
	})
	if err != nil {
		t.Fatal(err)
	}
	var pod atomic.Pointer[corev1.Pod]
	var creates atomic.Int32
	var replaceDuringLogs atomic.Bool
	var supersedeDuringLogs atomic.Bool
	var oversizedLogs atomic.Bool
	const logOutput = "app started\n  request complete\n"
	runtime := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if preflight != "" {
			t.Error("invalid deploy reached Kubernetes")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if !strings.HasPrefix(r.URL.Path, "/api/v1/namespaces/shop-runtime/pods") {
			t.Errorf("unexpected runtime path: %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost:
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			var created corev1.Pod
			if _, _, err := kubescheme.Codecs.UniversalDeserializer().Decode(body, nil, &created); err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			creates.Add(1)
			if created.Spec.NodeName != "node-a" || len(created.Spec.Containers) != 1 || created.Spec.Containers[0].Image != image {
				t.Errorf("unexpected admitted instance: %+v", created.Spec)
			}
			created.UID, created.ResourceVersion = "pod-uid", "1"
			created.Status = corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "127.0.0.1",
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: created.Spec.Containers[0].Name, ContainerID: "containerd://test",
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}},
				}},
			}
			if exitStartup {
				created.Status.Phase = corev1.PodFailed
				container := &created.Status.ContainerStatuses[0]
				container.State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					ContainerID: container.ContainerID, StartedAt: container.State.Running.StartedAt,
					FinishedAt: metav1.Now(), ExitCode: 1, Reason: "Error",
				}}
			}
			pod.Store(&created)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(&created)
		case r.Method == http.MethodGet && r.URL.Query().Get("watch") == "true":
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/log"):
			if r.URL.Query().Get("container") != "app" || r.URL.Query().Get("tailLines") != "2" || r.URL.Query().Get("follow") == "true" {
				t.Error("runtime received the wrong log scope")
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if replaceDuringLogs.Load() {
				replacement := pod.Load().DeepCopy()
				replacement.UID = "replacement"
				pod.Store(replacement)
			}
			if supersedeDuringLogs.Load() {
				head, err := store.CurrentRevision(r.Context(), space.ID, project.ID)
				if err != nil {
					t.Error(err)
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				if _, _, err := server.SubmitDeploy(r.Context(), store, server.DeploySubmission{
					SpaceID: space.ID, ProjectID: project.ID, IdempotencyKey: "next", Manifest: []byte(apiDeployManifest),
					ExpectedVersion: head.Version, ExpectedRevisionID: head.RevisionID,
				}); err != nil {
					t.Error(err)
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
			}
			w.Header().Set("Content-Type", "text/plain")
			if oversizedLogs.Load() {
				_, _ = io.WriteString(w, strings.Repeat("x", api.MaxLogSnapshotBytes+1))
				return
			}
			_, _ = w.Write([]byte(logOutput))
		case r.Method == http.MethodGet && pod.Load() != nil:
			_ = json.NewEncoder(w).Encode(pod.Load())
		default:
			t.Errorf("unexpected runtime request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer runtime.Close()
	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: runtime.Certificate().Raw})
	kubeconfig := fmt.Sprintf("apiVersion: v1\nkind: Config\ncurrent-context: test\nclusters:\n- name: test\n  cluster:\n    server: %s\n    certificate-authority-data: %s\ncontexts:\n- name: test\n  context: {cluster: test, user: test}\nusers:\n- name: test\n  user: {}\n", runtime.URL, base64.StdEncoding.EncodeToString(cert))
	if err := os.WriteFile(filepath.Join(dir, "kubeconfig"), []byte(kubeconfig), 0o600); err != nil {
		t.Fatal(err)
	}
	config := filepath.Join(dir, "deploy.json")
	data := fmt.Sprintf(`{"space-id":%q,"project-id":%q,"kubeconfig":"kubeconfig","namespace":"shop-runtime","node":"node-a","cpu-milli":100,"memory-bytes":67108864}`, space.ID, project.ID)
	if err := os.WriteFile(config, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	certPath, keyPath, httpClient := commandTLSFixture(t)
	endpoint, stop := runDeployServer(t, append(stateServeArgs(certPath, keyPath, path), "--deploy-config", config))
	defer stop()
	var stdout, stderr bytes.Buffer
	wantExit, wantStatus, wantProcess := cli.ExitOK, state.OperationSucceeded, "First readiness recorded: yes"
	wantCause := preflight
	wantCreates, wantProbe := int32(1), true
	if exitStartup {
		wantExit, wantStatus, wantProcess = cli.ExitError, state.OperationFailed, "runtime-exit"
		wantCause = "runtime-exit"
		wantProbe = false
	}
	if preflight != "" {
		wantExit, wantStatus, wantProcess = cli.ExitError, state.OperationFailed, "unobserved"
		wantCreates, wantProbe = 0, false
	}
	targetArgs := []string{space.ID + "/" + project.ID, "--endpoint", endpoint, "--ca-cert", certPath}
	deployArgs := append(append([]string{"deploy"}, targetArgs...), "--file", manifestPath)
	if code := cli.ExecuteContext(ctx, deployArgs, &stdout, &stderr); code != wantExit || !strings.Contains(stderr.String(), string(wantStatus)) {
		t.Fatalf("foreground deploy exited %d, want %d with %q; diagnostic=%q", code, wantExit, wantStatus, stderr.String())
	}
	if wantCause != "" && !strings.Contains(stderr.String(), wantCause) {
		t.Fatalf("foreground deploy omitted the failure cause %q: %s", wantCause, stderr.String())
	}
	id := strings.TrimSpace(stdout.String())
	if op, err := store.Get(ctx, project.ID, id); err != nil || op.Status != wantStatus ||
		(preflight != "" && (op.Version != 2 || !bytes.Contains(op.Result, []byte(preflight)))) {
		t.Fatalf("deploy receipt %q progress=%s want=%q error=%v", id, op.Status, wantStatus, err)
	}
	if op, err := store.Get(ctx, otherProject.ID, other.Operation.ID); err != nil || op.Status != state.OperationPending || creates.Load() != wantCreates || (probes.Load() > 0) != wantProbe {
		t.Fatalf("unexpected scope or readiness: other=%s creates=%d probes=%d error=%v", op.Status, creates.Load(), probes.Load(), err)
	}
	stdout.Reset()
	stderr.Reset()
	if code := cli.ExecuteContext(ctx, append([]string{"status"}, targetArgs...), &stdout, &stderr); code != cli.ExitOK ||
		!strings.Contains(stdout.String(), id) || !strings.Contains(stdout.String(), string(wantStatus)) || !strings.Contains(stdout.String(), wantProcess) {
		t.Fatalf("CLI status exit=%d output=%q error=%q", code, stdout.String(), stderr.String())
	}
	if wantCause != "" {
		if !strings.Contains(stdout.String(), wantCause) {
			t.Fatalf("status omitted the failure cause %q: %s", wantCause, stdout.String())
		}
		stdout.Reset()
		stderr.Reset()
		inspectArgs := []string{"operation", "inspect", id, "--endpoint", endpoint, "--ca-cert", certPath}
		if code := cli.ExecuteContext(ctx, inspectArgs, &stdout, &stderr); code != cli.ExitOK || !strings.Contains(stdout.String(), wantCause) {
			t.Fatalf("operation inspection exit=%d output=%q error=%q", code, stdout.String(), stderr.String())
		}
	}
	if preflight != "" {
		return
	}
	stdout.Reset()
	stderr.Reset()
	logArgs := append(append([]string{"logs"}, targetArgs...), "--tail", "2")
	if code := cli.ExecuteContext(ctx, logArgs, &stdout, &stderr); code != cli.ExitOK || stdout.String() != logOutput {
		t.Fatalf("CLI logs exit=%d bytes=%q error=%q", code, stdout.String(), stderr.String())
	}
	if exitStartup {
		return
	}
	logs, err := apiclient.New(endpoint, httpClient)
	if err != nil {
		t.Fatal(err)
	}
	target := apiclient.DeployTarget{SpaceID: space.ID, ProjectID: project.ID}
	expectLogError := func(target apiclient.DeployTarget, code int) {
		t.Helper()
		got, err := logs.ProjectLogs(ctx, target, token, "", 2)
		var status *apiclient.HTTPStatusError
		if !errors.As(err, &status) || status.StatusCode != code || len(got) > 0 {
			t.Fatalf("want HTTP %d without log bytes: bytes=%d error=%v", code, len(got), err)
		}
	}
	authResponse, err := httpClient.Get(endpoint + "/v1/spaces/" + space.ID + "/projects/" + project.ID + "/logs")
	if err != nil {
		t.Fatal(err)
	}
	authResponse.Body.Close()
	if authResponse.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated logs returned HTTP %d", authResponse.StatusCode)
	}
	for _, step := range []string{"running", "exited"} {
		if step == "exited" {
			exited := pod.Load().DeepCopy()
			exited.Status.Phase = corev1.PodSucceeded
			container := &exited.Status.ContainerStatuses[0]
			container.State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				ContainerID: container.ContainerID, StartedAt: container.State.Running.StartedAt,
				FinishedAt: metav1.Now(), Reason: "Completed",
			}}
			pod.Store(exited)
		}
		if got, err := logs.ProjectLogs(ctx, target, token, "", 2); err != nil || !bytes.Equal(got, []byte(logOutput)) {
			t.Fatalf("%s process logs bytes=%q error=%v", step, got, err)
		}
	}
	foreign := apiclient.DeployTarget{SpaceID: space.ID, ProjectID: otherProject.ID}
	expectLogError(foreign, http.StatusNotFound)
	oversizedLogs.Store(true)
	expectLogError(target, http.StatusRequestEntityTooLarge)
	oversizedLogs.Store(false)
	original := pod.Load()
	replaceDuringLogs.Store(true)
	expectLogError(target, http.StatusConflict)
	replaceDuringLogs.Store(false)
	pod.Store(original)
	supersedeDuringLogs.Store(true)
	expectLogError(target, http.StatusConflict)
	expectLogError(target, http.StatusNotFound)
}
