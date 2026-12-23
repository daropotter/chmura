package k3s_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/engine/k3s"
	"github.com/daropotter/chmura/internal/probe"
	"github.com/daropotter/chmura/internal/server"
	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
	"github.com/daropotter/chmura/internal/supervision"
)

func TestDeployWorkerDispatchesCurrentWorkAndRecoversAdmittedPlacement(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	path, store, prepared := prepareDeployFixture(t)
	submission := server.DeploySubmission{
		SpaceID: prepared.Project.SpaceID, ProjectID: prepared.Project.ID, IdempotencyKey: "next", Manifest: []byte(deployManifest),
		ExpectedVersion: prepared.Selection.Version, ExpectedRevisionID: prepared.Selection.RevisionID,
	}
	accepted, _, err := server.SubmitDeploy(ctx, store, submission)
	if err != nil {
		t.Fatal(err)
	}
	standalone, _, err := store.Accept(ctx, state.Submission{
		Scope: prepared.Project.ID, Kind: "deploy", IdempotencyKey: "standalone", Intent: []byte("{}"),
	})
	if err != nil {
		t.Fatal(err)
	}
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ready" {
			t.Errorf("unexpected readiness path: %q", r.URL.Path)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer app.Close()
	runtime := &podStore{}
	monitor := k3s.Supervisor{
		Resolver: k3s.Resolver{Client: creationClient(t, runtime)},
		Network: probe.Network{DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, app.Listener.Addr().String())
		}},
	}
	placements, runtimeLookups := 0, 0
	worker := server.DeployWorker{
		Store: store, Slots: &supervision.SlotRunner{},
		Runtime: func(_ context.Context, clusterID string) (k3s.Supervisor, error) {
			runtimeLookups++
			if clusterID != prepared.ClusterID {
				t.Fatalf("execution used another cluster: %s", clusterID)
			}
			return monitor, nil
		},
		Place: func(_ context.Context, work server.PreparedDeploy) (k3s.InstanceRequest, error) {
			placements++
			if work.Selection != accepted.Selection || work.Project != prepared.Project || work.Plan.ApplicationName != "web" {
				t.Fatalf("worker planned the wrong deploy: %+v", work)
			}
			instance := creationRequest(t)
			instance.ResolvedImage = "ghcr.io/acme/web@sha256:" + strings.Repeat("a", 64)
			return instance, nil
		},
	}
	if err := worker.RunOnce(ctx); !errors.Is(err, k3s.ErrInstanceUnavailable) {
		t.Fatalf("pending Pod did not return retryable discovery: %v", err)
	}
	if placements != 1 || runtimeLookups != 1 {
		t.Fatalf("unexpected worker activity: placements=%d runtimes=%d", placements, runtimeLookups)
	}
	// The newer deploy canceled the first one when it was accepted.
	for id, want := range map[string]state.OperationStatus{prepared.Selection.OperationID: state.OperationCanceled, standalone.ID: state.OperationPending} {
		if op, err := store.Get(ctx, prepared.Project.ID, id); err != nil || op.Status != want {
			t.Fatalf("worker changed an ineligible operation: %+v error=%v", op, err)
		}
	}
	if _, creates, pods := runtime.counts(); creates != 1 || pods != 1 {
		t.Fatalf("pending deploy did not retain one instance: creates=%d pods=%d", creates, pods)
	}
	runtime.mu.Lock()
	var identity k3s.PodIdentity
	for _, pod := range runtime.pods {
		identity = k3s.PodIdentity{PodName: pod.Name, ContainerName: pod.Spec.Containers[0].Name}
	}
	runtime.mu.Unlock()
	startDeployFixtureProcess(runtime, identity)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := sqlite.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	worker.Store, worker.Slots = reopened, &supervision.SlotRunner{}
	worker.Place = func(context.Context, server.PreparedDeploy) (k3s.InstanceRequest, error) {
		t.Fatal("resumed deploy requested a new placement")
		return k3s.InstanceRequest{}, nil
	}
	if err := worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if op, err := reopened.Get(ctx, prepared.Project.ID, accepted.Operation.ID); err != nil || op.Status != state.OperationSucceeded {
		t.Fatalf("worker did not complete recovered deploy: %+v error=%v", op, err)
	}
	if err := worker.RunOnce(ctx); err != nil || runtimeLookups != 2 {
		t.Fatalf("worker redispatched terminal work: runtimes=%d error=%v", runtimeLookups, err)
	}
	if _, creates, pods := runtime.counts(); creates != 1 || pods != 1 {
		t.Fatalf("resumed deploy created another instance: creates=%d pods=%d", creates, pods)
	}
}

func TestDeployWorkerRecoversStartWithoutAdmission(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	path, store, prepared := prepareDeployFixture(t)
	interrupted := errors.New("interrupted before admission")
	runtime := &podStore{}
	monitor := k3s.Supervisor{Resolver: k3s.Resolver{Client: creationClient(t, runtime)}}
	placements := 0
	worker := server.DeployWorker{
		Store: interruptedDeployAdmission{store, interrupted}, Slots: &supervision.SlotRunner{},
		Runtime: func(context.Context, string) (k3s.Supervisor, error) { return monitor, nil },
		Place: func(_ context.Context, work server.PreparedDeploy) (k3s.InstanceRequest, error) {
			placements++
			if work.OperationVersion != prepared.OperationVersion {
				t.Fatalf("placement used the wrong start version: %d", work.OperationVersion)
			}
			instance := creationRequest(t)
			instance.ResolvedImage = "ghcr.io/acme/web@sha256:" + strings.Repeat("a", 64)
			return instance, nil
		},
	}
	if err := worker.RunOnce(ctx); !errors.Is(err, interrupted) {
		t.Fatalf("did not interrupt admission after start: %v", err)
	}
	if op, err := store.Get(ctx, prepared.Project.ID, prepared.Selection.OperationID); err != nil || op.Status != state.OperationRunning || op.Version != prepared.OperationVersion+1 {
		t.Fatalf("start was not committed: %+v error=%v", op, err)
	}
	slot := prepared.Plan.ApplicationName + "/0"
	if _, err := store.CurrentGeneration(ctx, prepared.Project.ID, slot); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("interrupted admission changed the slot: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := sqlite.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	worker.Store, worker.Slots = reopened, &supervision.SlotRunner{}
	if err := worker.RunOnce(ctx); !errors.Is(err, k3s.ErrInstanceUnavailable) {
		t.Fatalf("worker did not resume through admission and instance creation: %v", err)
	}
	generation, err := reopened.CurrentGeneration(ctx, prepared.Project.ID, slot)
	if err != nil || generation.OperationID != prepared.Selection.OperationID || generation.Version != 1 || placements != 2 {
		t.Fatalf("worker did not admit the original deploy: %+v placements=%d error=%v", generation, placements, err)
	}
}

type interruptedDeployAdmission struct {
	*sqlite.Store
	cause error
}

func (s interruptedDeployAdmission) AdmitDeployGeneration(context.Context, state.DeployGenerationRequest) (state.Generation, bool, error) {
	return state.Generation{}, false, s.cause
}
