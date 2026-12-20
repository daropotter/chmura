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

	"github.com/daropotter/chmura/internal/cli"
	"github.com/daropotter/chmura/internal/state"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/tools/clientcmd"
)

// TestDeployOnK3s is an opt-in acceptance test against a disposable cluster.
func TestDeployOnK3s(t *testing.T) {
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

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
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
	config, err := json.Marshal(deployConfig{SpaceID: spaceID, ProjectID: projectID, Kubeconfig: kubeconfig,
		Namespace: namespace.Name, Node: node, CPUMilli: 100, MemoryBytes: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(dir, "deploy.json")
	if err := os.WriteFile(configPath, config, 0o600); err != nil {
		t.Fatal(err)
	}
	const manifest = `version: 1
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
	manifestPath := filepath.Join(dir, "chmura.yaml")
	if err := os.WriteFile(manifestPath, []byte(manifest), 0o600); err != nil {
		t.Fatal(err)
	}
	endpoint, _ := runDeployServer(t, append(stateServeArgs(cert, key, path), "--deploy-config", configPath))
	target := spaceID + "/" + projectID
	id := strings.TrimSpace(run(t, endpoint, "deploy", target, "--file", manifestPath))
	if id == "" {
		t.Fatal("deploy returned no operation ID")
	}
	status := run(t, endpoint, "status", target)
	if !strings.Contains(status, id) || !strings.Contains(status, string(state.OperationSucceeded)) ||
		!strings.Contains(status, "First readiness recorded: yes") {
		t.Fatalf("status omitted the successful ready deploy: %s", status)
	}
	if logs := run(t, endpoint, "logs", target); !strings.Contains(logs, `"GET / HTTP/1.1" 200`) {
		t.Fatal("logs omitted the successful HTTP readiness request")
	}
}
