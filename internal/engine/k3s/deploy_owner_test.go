package k3s_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/engine/k3s"
	"github.com/daropotter/chmura/internal/probe"
	"github.com/daropotter/chmura/internal/server"
	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
	"github.com/daropotter/chmura/internal/supervision"
)

func TestDeployOwnerRunsPreparedDeployAndRecoversCompletion(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	path, store, prepared := prepareDeployFixture(t)
	instance := creationRequest(t)
	instance.Plan = prepared.Plan
	instance.ResolvedImage = "ghcr.io/acme/web@sha256:" + strings.Repeat("a", 64)
	request := k3s.DeployOwnerRequest{
		Start: state.DeployStart{
			SpaceID: prepared.Project.SpaceID, ProjectID: prepared.Project.ID, OperationID: prepared.Selection.OperationID,
			RevisionID: prepared.Selection.RevisionID, RevisionVersion: prepared.Selection.Version,
			OperationVersion: prepared.OperationVersion, IdempotencyKey: "start",
		},
		SlotID: "web/0", GenerationID: "first", Instance: instance,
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
	slots := &supervision.SlotRunner{}
	runtime := &podStore{}
	owner := k3s.DeployOwner{Slots: slots, Supervisor: k3s.Supervisor{
		Resolver: k3s.Resolver{Client: creationClient(t, runtime)},
		Network: probe.Network{DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, app.Listener.Addr().String())
		}},
	}}
	if err := slots.Run(ctx, request.Start.ProjectID, request.SlotID, func(ctx context.Context) error {
		_, err := owner.Run(ctx, store, request)
		return err
	}); !errors.Is(err, state.ErrConflict) {
		t.Fatalf("occupied slot accepted deploy work: %v", err)
	}
	if op, err := store.Get(ctx, request.Start.ProjectID, request.Start.OperationID); err != nil || op.Status != state.OperationPending {
		t.Fatalf("occupied slot changed progress: %+v error=%v", op, err)
	}
	if op, err := owner.Run(ctx, store, request); !errors.Is(err, k3s.ErrInstanceUnavailable) || op.ID != "" {
		t.Fatalf("pending Pod produced a completion: %+v error=%v", op, err)
	}
	if op, err := store.Get(ctx, request.Start.ProjectID, request.Start.OperationID); err != nil || op.Status != state.OperationRunning {
		t.Fatalf("pending Pod did not leave running progress: %+v error=%v", op, err)
	}
	if _, creates, pods := runtime.counts(); creates != 1 || pods != 1 {
		t.Fatalf("unexpected runtime after startup: creates=%d pods=%d", creates, pods)
	}
	runtime.mu.Lock()
	var identity k3s.PodIdentity
	for _, pod := range runtime.pods {
		identity = k3s.PodIdentity{PodName: pod.Name, ContainerName: pod.Spec.Containers[0].Name}
	}
	runtime.mu.Unlock()
	startDeployFixtureProcess(runtime, identity)
	lostReply := errors.New("lost completion reply")
	if op, err := owner.Run(ctx, deployCompletionReplyLost{store, lostReply}, request); !errors.Is(err, lostReply) || op.ID != "" {
		t.Fatalf("lost completion returned a result: %+v error=%v", op, err)
	}
	if op, err := store.Get(ctx, request.Start.ProjectID, request.Start.OperationID); err != nil || op.Status != state.OperationSucceeded || probes.Load() < 2 {
		t.Fatalf("readiness did not complete deploy: %+v probes=%d error=%v", op, probes.Load(), err)
	}
	if _, creates, pods := runtime.counts(); creates != 1 || pods != 1 {
		t.Fatalf("resuming startup created another instance: creates=%d pods=%d", creates, pods)
	}
	if _, _, err := server.SubmitDeploy(ctx, store, server.DeploySubmission{
		SpaceID: request.Start.SpaceID, ProjectID: request.Start.ProjectID, IdempotencyKey: "next", Manifest: []byte(deployManifest),
		ExpectedVersion: request.Start.RevisionVersion, ExpectedRevisionID: request.Start.RevisionID,
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := sqlite.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	owner.Supervisor.Resolver.Client = apiClient(t, func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("completed deploy touched runtime: %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusForbidden)
	})
	if op, err := owner.Run(ctx, reopened, request); err != nil || op.ID != request.Start.OperationID || op.Status != state.OperationSucceeded || len(op.Result) == 0 {
		t.Fatalf("completion did not recover: %+v error=%v", op, err)
	}
	request.Instance.CPUMilli++
	if op, err := owner.Run(ctx, reopened, request); !errors.Is(err, state.ErrConflict) || op.ID != "" {
		t.Fatalf("changed allocation recovered completion: %+v error=%v", op, err)
	}
}

type deployCompletionReplyLost struct {
	*sqlite.Store
	cause error
}

func (s deployCompletionReplyLost) CompleteDeploy(ctx context.Context, request state.DeployCompletion) (state.Operation, bool, error) {
	if _, _, err := s.Store.CompleteDeploy(ctx, request); err != nil {
		return state.Operation{}, false, err
	}
	return state.Operation{}, false, s.cause
}
