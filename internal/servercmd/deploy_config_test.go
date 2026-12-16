package servercmd

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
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
	_, _, stop := startDeployServer(t, path, "--deploy-config", config)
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
}
