package k3s_test

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/engine/k3s"
	"github.com/daropotter/chmura/internal/probe"
	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
)

func deployReadinessFixture(t *testing.T, ctx context.Context, app http.HandlerFunc, dropWatch bool) (string, *sqlite.Store, state.DeployGenerationSelection, k3s.PodIdentity, k3s.Supervisor) {
	t.Helper()
	path, store, selection := deployCreationFixture(t, nil)
	runtime := &podStore{}
	creator := k3s.Creator{Client: creationClient(t, runtime)}
	created, err := creator.EnsureAdmittedDeploy(ctx, store, selection)
	if err != nil {
		t.Fatal(err)
	}
	startDeployFixtureProcess(runtime, created.Identity)
	runtime.mu.Lock()
	pod := runtime.pods[created.Identity.PodName].DeepCopy()
	runtime.mu.Unlock()
	pod.Status.PodIP = "192.0.2.1"
	client := apiClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("readiness changed runtime: %s", r.Method)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("watch") == "true" {
			openWatch(w)
			if !dropWatch {
				<-r.Context().Done()
			}
			return
		}
		_ = json.NewEncoder(w).Encode(pod)
	})
	resolver := k3s.Resolver{Client: client}
	if _, err := resolver.BindDeployProcess(ctx, store, selection, created.Identity); err != nil {
		t.Fatal(err)
	}
	probes := httptest.NewServer(app)
	t.Cleanup(probes.Close)
	supervisor := k3s.Supervisor{Resolver: resolver, Network: probe.Network{
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, probes.Listener.Addr().String())
		},
	}}
	return path, store, selection, created.Identity, supervisor
}

func TestAwaitDeployReadinessUsesFullThresholdAndRecoversAfterReopen(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	secondProbe, release := make(chan struct{}), make(chan struct{})
	var probes atomic.Int32
	path, store, selection, identity, supervisor := deployReadinessFixture(t, ctx, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ready" {
			t.Errorf("unexpected readiness path: %q", r.URL.Path)
		}
		if probes.Add(1) == 2 {
			close(secondProbe)
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		w.WriteHeader(http.StatusOK)
	}, false)
	type result struct {
		process state.Process
		err     error
	}
	done := make(chan result, 1)
	go func() {
		p, err := supervisor.AwaitDeployReadiness(ctx, store, selection, identity)
		done <- result{p, err}
	}()
	select {
	case <-secondProbe:
	case got := <-done:
		t.Fatalf("readiness returned before reaching the configured threshold: %+v", got)
	case <-ctx.Done():
		t.Fatal("second readiness probe did not start")
	}
	before, err := store.GetProcess(ctx, selection.ProjectID, selection.SlotID, selection.GenerationID)
	if err != nil || before.EverReady {
		t.Fatalf("one successful probe was enough to persist readiness: %+v error=%v", before, err)
	}
	close(release)
	select {
	case got := <-done:
		if got.err != nil || !got.process.EverReady || got.process.Terminal != nil || !got.process.StartedAt.Equal(before.StartedAt) {
			t.Fatalf("first readiness was not acknowledged: %+v", got)
		}
	case <-ctx.Done():
		t.Fatal("readiness did not complete")
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := sqlite.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got, err := (k3s.Supervisor{}).AwaitDeployReadiness(ctx, reopened, selection, identity); err != nil || !got.EverReady || !got.StartedAt.Equal(before.StartedAt) {
		t.Fatalf("first readiness was not recovered from SQLite: %+v error=%v", got, err)
	}
	if op, err := reopened.Get(ctx, selection.ProjectID, selection.OperationID); err != nil || op.Status != state.OperationRunning || len(op.Result) != 0 {
		t.Fatalf("readiness changed rollout outcome: status=%q error=%v", op.Status, err)
	}
}

func TestAwaitDeployReadinessRejectsRevisionSupersededBeforeWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, store, selection, identity, supervisor := deployReadinessFixture(t, ctx, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}, false)
	if got, err := supervisor.AwaitDeployReadiness(ctx, supersededDeployBinding{store}, selection, identity); !errors.Is(err, state.ErrConflict) || got.EverReady {
		t.Fatalf("superseded deploy acknowledged readiness: %+v error=%v", got, err)
	}
	if got, err := store.GetProcess(ctx, selection.ProjectID, selection.SlotID, selection.GenerationID); err != nil || got.EverReady {
		t.Fatalf("superseded deploy persisted readiness: %+v error=%v", got, err)
	}
}

func TestAwaitDeployReadinessRejectsLostObservation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, store, selection, identity, supervisor := deployReadinessFixture(t, ctx, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}, true)
	if got, err := supervisor.AwaitDeployReadiness(ctx, store, selection, identity); !errors.Is(err, k3s.ErrObservationLost) || got.EverReady {
		t.Fatalf("lost watch acknowledged readiness: %+v error=%v", got, err)
	}
	if got, err := store.GetProcess(ctx, selection.ProjectID, selection.SlotID, selection.GenerationID); err != nil || got.EverReady || got.Terminal != nil {
		t.Fatalf("lost watch changed retained process history: %+v error=%v", got, err)
	}
}
