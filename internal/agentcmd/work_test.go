package agentcmd

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"

	"github.com/daropotter/chmura/internal/api/agentv1"
	"github.com/daropotter/chmura/internal/deployment"
	"github.com/daropotter/chmura/internal/engine/k3s"
	"github.com/daropotter/chmura/internal/manifest"
)

// retiringPod is one instance behind a small Pod API. Its process stops at once
// when the instance gets an active deadline.
type retiringPod struct {
	mu        sync.Mutex
	pod       *corev1.Pod // nil once deleted
	noPatch   bool
	onStopped func() // runs once, before the stopped instance is returned
}

func (p *retiringPod) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	defer p.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	refuse := func(code int, reason metav1.StatusReason) {
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(metav1.Status{TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"}, Status: metav1.StatusFailure, Code: int32(code), Reason: reason})
	}
	switch {
	case p.pod == nil:
		refuse(http.StatusNotFound, metav1.StatusReasonNotFound)
		return
	case r.Method == http.MethodPatch && p.noPatch:
		refuse(http.StatusForbidden, metav1.StatusReasonForbidden)
		return
	case r.Method == http.MethodPatch:
		deadline := int64(1)
		p.pod.Spec.ActiveDeadlineSeconds, p.pod.ResourceVersion, p.pod.Status.Phase = &deadline, "2", corev1.PodFailed
	case r.Method == http.MethodGet && p.pod.Status.Phase == corev1.PodFailed && p.onStopped != nil:
		p.onStopped()
		p.onStopped = nil
	}
	_ = json.NewEncoder(w).Encode(p.pod)
	if r.Method == http.MethodDelete {
		p.pod = nil
	}
}

func (p *retiringPod) exists() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.pod != nil
}

func retiringWork(t *testing.T, diagnostics *bytes.Buffer) (*nodeWork, *retiringPod, func(keepLogs bool) *agentv1.DesiredState) {
	t.Helper()
	project, err := manifest.Parse([]byte("version: 1\nname: shop\napplications:\n  web:\n    source: {image: ghcr.io/acme/web}\n    ports:\n      web: {number: 8080, protocol: tcp}\n    health:\n      check:\n        tcp: {port: web}\n"))
	if err != nil {
		t.Fatal(err)
	}
	plan, err := deployment.PlanInstance(project, "web")
	if err != nil {
		t.Fatal(err)
	}
	request := k3s.InstanceRequest{Namespace: "shop", NodeName: "node-a", Plan: *plan, CPUMilli: 100, MemoryBytes: 64 << 20,
		ResolvedImage: "ghcr.io/acme/web@sha256:" + strings.Repeat("a", 64)}
	intent, err := k3s.EncodeDeployGenerationIntent("op_deploy", request)
	if err != nil {
		t.Fatal(err)
	}
	request.IdempotencyKey = "deploy-instance:op_deploy"
	pod, err := k3s.PrepareInstance(request)
	if err != nil {
		t.Fatal(err)
	}
	pod.UID, pod.ResourceVersion, pod.Status.Phase = "uid", "1", corev1.PodRunning
	runtime := &retiringPod{pod: pod}
	api := httptest.NewServer(runtime)
	client, err := coreclient.NewForConfig(&rest.Config{Host: api.URL, QPS: -1, ContentConfig: rest.ContentConfig{ContentType: "application/json"}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	work := newNodeWork(ctx, &k3s.Supervisor{Resolver: k3s.Resolver{Client: client}}, diagnostics)
	t.Cleanup(func() {
		cancel()
		work.running.Wait()
		api.Close()
	})
	return work, runtime, func(keepLogs bool) *agentv1.DesiredState {
		return &agentv1.DesiredState{Retirements: []*agentv1.Assignment{{Version: 7, ProjectId: "project", SlotId: "web/0", GenerationId: "one",
			OperationId: "op_deploy", Intent: intent, RecordedProcess: &agentv1.RecordedProcess{Failed: true}, KeepLogs: keepLogs}}}
	}
}

// awaitRetirement waits for the next report and checks its outcome.
func awaitRetirement(t *testing.T, work *nodeWork, session int, logsKept bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if reports := work.unsentRetirements(session); len(reports) > 0 {
			if len(reports) != 1 || reports[0].GetVersion() != 7 || reports[0].GetLogsKept() != logsKept {
				t.Fatalf("reports %+v, want version 7 with its logs kept: %v", reports, logsKept)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the retirement was not reported")
		}
	}
}

// The next deploy can come before the server handled the report of kept logs.
// The server then asks for the same version again, without a state in between.
func TestKeptLogsAreRemovedWhenTheServerGivesThemUp(t *testing.T) {
	t.Run("after the report", func(t *testing.T) {
		work, runtime, retire := retiringWork(t, &bytes.Buffer{})
		work.apply(retire(true))
		awaitRetirement(t, work, 1, true)
		work.apply(retire(true))
		awaitRetirement(t, work, 2, true)
		if !runtime.exists() {
			t.Fatal("the instance was removed with its logs")
		}
		work.apply(retire(false))
		awaitRetirement(t, work, 2, false)
		if runtime.exists() {
			t.Fatal("the instance was reported as gone but still exists")
		}
	})
	t.Run("before the report", func(t *testing.T) {
		work, runtime, retire := retiringWork(t, &bytes.Buffer{})
		runtime.onStopped = func() { work.apply(retire(false)) }
		work.apply(retire(true))
		awaitRetirement(t, work, 1, false)
		if runtime.exists() {
			t.Fatal("the instance was reported as gone but still exists")
		}
	})
}

func TestRefusedStopRemovesTheInstanceAndSaysSo(t *testing.T) {
	var diagnostics bytes.Buffer
	work, runtime, retire := retiringWork(t, &diagnostics)
	runtime.noPatch = true
	work.apply(retire(true))
	awaitRetirement(t, work, 1, false)
	work.running.Wait()
	if runtime.exists() || !strings.Contains(diagnostics.String(), "web/0") || !strings.Contains(diagnostics.String(), "logs") {
		t.Fatalf("instance exists: %v, diagnostics: %q", runtime.exists(), diagnostics.String())
	}
}
