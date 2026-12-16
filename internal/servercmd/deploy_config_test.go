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
	"github.com/daropotter/chmura/internal/identity"
	"github.com/daropotter/chmura/internal/server"
	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubescheme "k8s.io/client-go/kubernetes/scheme"
)

func TestCommandRunsConfiguredSingleProjectDeploys(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 7*time.Second)
	defer cancel()
	dir := t.TempDir()
	path := filepath.Join(dir, "state.db")
	store, err := sqlite.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	token := strings.Repeat("a", 64)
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
	submit := func(name string) (state.Project, state.Operation) {
		t.Helper()
		project, _, err := store.CreateProject(ctx, state.CreateProjectRequest{Name: name, SpaceID: space.ID, IdempotencyKey: name})
		if err != nil {
			t.Fatal(err)
		}
		manifest := fmt.Sprintf("version: 1\nname: %s\napplications:\n  web:\n    source: {image: %s}\n    ports:\n      web: {number: %d, protocol: http}\n    health:\n      check:\n        http: {port: web, path: /ready}\n", name, image, port)
		deploy, _, err := server.SubmitDeploy(ctx, store, server.DeploySubmission{
			SpaceID: space.ID, ProjectID: project.ID, IdempotencyKey: "deploy", Manifest: []byte(manifest),
		})
		if err != nil {
			t.Fatal(err)
		}
		return project, deploy.Operation
	}
	project, selected := submit("shop")
	otherProject, other := submit("other")
	var pod atomic.Pointer[corev1.Pod]
	var creates atomic.Int32
	var replaceDuringLogs atomic.Bool
	var supersedeDuringLogs atomic.Bool
	var oversizedLogs atomic.Bool
	const logOutput = "app started\n  request complete\n"
	runtime := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
	httpClient, endpoint, stop := startDeployServer(t, path, "--deploy-config", config)
	defer stop()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		op, err := store.Get(ctx, project.ID, selected.ID)
		if err != nil {
			t.Fatal(err)
		}
		if op.Status == state.OperationSucceeded {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("configured deploy did not finish: status=%q creates=%d probes=%d", op.Status, creates.Load(), probes.Load())
		case <-ticker.C:
		}
	}
	if op, err := store.Get(ctx, otherProject.ID, other.ID); err != nil || op.Status != state.OperationPending || creates.Load() != 1 || probes.Load() == 0 {
		t.Fatalf("unexpected scope or readiness: other=%s creates=%d probes=%d error=%v", op.Status, creates.Load(), probes.Load(), err)
	}
	logs, err := apiclient.New(endpoint, httpClient)
	if err != nil {
		t.Fatal(err)
	}
	target := apiclient.DeployTarget{SpaceID: space.ID, ProjectID: project.ID}
	expectLogError := func(target apiclient.DeployTarget, code int) {
		t.Helper()
		got, err := logs.ProjectLogs(ctx, target, token, 2)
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
		if got, err := logs.ProjectLogs(ctx, target, token, 2); err != nil || !bytes.Equal(got, []byte(logOutput)) {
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
