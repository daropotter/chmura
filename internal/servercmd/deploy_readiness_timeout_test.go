package servercmd

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/daropotter/chmura/internal/engine/k3s"
	"github.com/daropotter/chmura/internal/server"
	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
)

// waitingDeploys is an installation whose node has an agent that never reports
// by itself. The worker's clock is the one of the synctest bubble.
type waitingDeploys struct {
	t                          *testing.T
	ctx                        context.Context
	store                      *sqlite.Store
	worker                     server.DeployWorker
	nodeID, spaceID, projectID string
	head                       state.RevisionSelection
}

// heldStore makes one pass of the worker take a while, as when the server is paused.
type heldStore struct {
	server.DeployWorkerStore
	hold *atomic.Int64 // nanoseconds
}

func (s heldStore) ListDeployWork(ctx context.Context, key string) ([]state.DeployWork, error) {
	time.Sleep(time.Duration(s.hold.Swap(0)))
	return s.DeployWorkerStore.ListDeployWork(ctx, key)
}

type otherRelease struct{ server.DeployWorkerStore }

func (s otherRelease) GetRevision(ctx context.Context, space, project, id string) (state.Revision, error) {
	revision, err := s.DeployWorkerStore.GetRevision(ctx, space, project, id)
	revision.Manifest = append(revision.Manifest, "unknown-key: true\n"...)
	return revision, err
}

func (d *waitingDeploys) submit(version, settings string) state.DeployGenerationSelection {
	d.t.Helper()
	accepted, _, err := server.SubmitDeploy(d.ctx, d.store, server.DeploySubmission{SpaceID: d.spaceID, ProjectID: d.projectID, IdempotencyKey: version,
		ExpectedVersion: d.head.Version, ExpectedRevisionID: d.head.RevisionID,
		Manifest: []byte(fmt.Sprintf("version: 1\nname: shop\napplications:\n  web:\n    source: {image: ghcr.io/acme/web@sha256:%s}\n    ports:\n      web: {number: 80, protocol: tcp}\n%s",
			strings.Repeat(version, 64), cmp.Or(settings, "    health: {check: {tcp: {port: web}}}\n")))})
	if err != nil {
		d.t.Fatal(err)
	}
	d.head = accepted.Selection
	id := accepted.Operation.ID
	return state.DeployGenerationSelection{SpaceID: d.spaceID, ProjectID: d.projectID, SlotID: "web/0", GenerationID: id, OperationID: id}
}

// ready records first readiness, and completes the deploy unless the report was cut off.
func (d *waitingDeploys) ready(deploy state.DeployGenerationSelection, complete bool) error {
	process := state.ProcessObservation{Scope: d.projectID, SlotID: deploy.SlotID, GenerationID: deploy.GenerationID,
		IdempotencyKey: "bind", Identity: []byte("process-" + deploy.GenerationID), StartedAt: time.Now().UTC()}
	if _, _, err := d.store.RecordDeployProcess(d.ctx, deploy, process); err != nil {
		return err
	}
	process.IdempotencyKey, process.EverReady = "ready", true
	if _, _, err := d.store.RecordDeployProcess(d.ctx, deploy, process); err != nil || !complete {
		return err
	}
	_, _, err := d.store.CompleteDeploy(d.ctx, state.DeployCompletion{Selection: deploy, OperationVersion: 2, IdempotencyKey: "complete"})
	return err
}

// passes is the time between two passes. It is longer than the server's, because
// the race detector makes each of them slow. A deploy ends at most three passes
// after its time.
const (
	passes = 5 * time.Second
	late   = 3 * passes
)

// serve runs the worker until the returned function is called.
func (d *waitingDeploys) serve(worker server.DeployWorker) (stop func()) {
	ctx, cancel := context.WithCancel(d.ctx)
	done := make(chan struct{})
	go func() { defer close(done); _ = worker.Run(ctx, passes, func(error) {}) }()
	return func() { cancel(); <-done }
}

func (d *waitingDeploys) expect(moment string, deploy state.DeployGenerationSelection, status state.OperationStatus, cause string) {
	d.t.Helper()
	progress, err := d.store.GetDeployProgress(d.ctx, deploy.OperationID)
	if err != nil || progress.Status != status || progress.FailureCause != cause {
		d.t.Fatalf("%s: deploy is %s %q, want %s %q; %v", moment, progress.Status, progress.FailureCause, status, cause, err)
	}
}

func TestDeployFailsWhenItIsNotReadyInTime(t *testing.T) {
	fixture, runtime := enrollAgent(t), newNodeRuntime(t)
	fixture.stopServer()
	awaitExit(t, fixture.serverDone, 130, 5*time.Second, "first server")
	config, target := writeAgentDeployConfig(t, fixture, runtime, fixture.nodeID)
	content, err := os.ReadFile(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	snapshot := string(content)
	// check starts with a version that works and an update that nobody runs.
	check := func(name, settings string, then func(*testing.T, *waitingDeploys, state.DeployGenerationSelection, state.DeployGenerationSelection)) {
		t.Run(name, func(t *testing.T) {
			path := writeTestFile(t, "state.db", snapshot)
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				store, err := sqlite.Open(ctx, path)
				if err != nil {
					t.Fatal(err)
				}
				defer store.Close()
				worker, err := configureProjectDeploy(ctx, http.NewServeMux(), store, config, true, nil)
				if err != nil {
					t.Fatal(err)
				}
				d := &waitingDeploys{t: t, ctx: ctx, store: store, worker: worker, nodeID: fixture.nodeID}
				d.spaceID, d.projectID, _ = strings.Cut(target, "/")
				first := d.submit("a", "")
				if err := errors.Join(worker.RunOnce(ctx), d.ready(first, true)); err != nil {
					t.Fatal(err)
				}
				then(t, d, first, d.submit("b", settings))
			})
		})
	}

	check("default", "", func(t *testing.T, d *waitingDeploys, first, update state.DeployGenerationSelection) {
		stop := d.serve(d.worker)
		defer stop()
		time.Sleep(5*time.Minute - 2*time.Second)
		d.expect("in time", update, state.OperationRunning, "")
		time.Sleep(late)
		d.expect("too late", update, state.OperationFailed, "readiness-timeout")
		// The earlier version stays, and the node stops the new one if it started it.
		assigned, err := d.store.ListNodeAssignments(d.ctx, d.nodeID)
		if err != nil || len(assigned) != 1 || assigned[0].Generation.ID != first.GenerationID {
			t.Fatalf("assigned after the timeout: %+v, %v", assigned, err)
		}
		retired, err := d.store.ListNodeRetirements(d.ctx, d.nodeID)
		if err != nil || len(retired) != 1 || retired[0].Generation.ID != update.GenerationID || !retired[0].KeepLogs {
			t.Fatalf("retired after the timeout: %+v, %v", retired, err)
		}
		if err := d.ready(update, true); !errors.Is(err, state.ErrConflict) {
			t.Fatalf("a failed deploy became ready: %v", err)
		}
		// The next deploy has its own time.
		next := d.submit("c", "")
		time.Sleep(4 * time.Minute)
		if err := d.ready(next, true); err != nil {
			t.Fatal(err)
		}
		d.expect("next deploy", next, state.OperationSucceeded, "")
	})
	check("ready just in time", "", func(t *testing.T, d *waitingDeploys, _, update state.DeployGenerationSelection) {
		stop := d.serve(d.worker)
		defer stop()
		time.Sleep(5*time.Minute - 2*time.Second)
		if err := d.ready(update, true); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Minute)
		d.expect("ready", update, state.OperationSucceeded, "")
	})
	check("long startup-timeout", "    health: {check: {tcp: {port: web}}, startup-timeout: 10m}\n", func(t *testing.T, d *waitingDeploys, _, update state.DeployGenerationSelection) {
		stop := d.serve(d.worker)
		defer stop()
		time.Sleep(13*time.Minute - 2*time.Second)
		d.expect("in time", update, state.OperationRunning, "")
		time.Sleep(late)
		d.expect("too late", update, state.OperationFailed, "readiness-timeout")
	})
	check("server restarted", "", func(t *testing.T, d *waitingDeploys, _, update state.DeployGenerationSelection) {
		stop := d.serve(d.worker)
		time.Sleep(4 * time.Minute)
		stop()
		stop = d.serve(d.worker)
		defer func() { stop() }()
		time.Sleep(4 * time.Minute)
		d.expect("after the restart", update, state.OperationRunning, "")
		time.Sleep(time.Minute + late)
		d.expect("too late", update, state.OperationFailed, "readiness-timeout")
	})
	check("server paused", "", func(t *testing.T, d *waitingDeploys, _, update state.DeployGenerationSelection) {
		var hold atomic.Int64
		d.worker.Store = heldStore{d.worker.Store, &hold}
		stop := d.serve(d.worker)
		defer stop()
		time.Sleep(4*time.Minute + 500*time.Millisecond)
		hold.Store(int64(time.Hour))
		time.Sleep(time.Hour + 4*time.Minute)
		d.expect("after the pause", update, state.OperationRunning, "")
		time.Sleep(time.Minute + late)
		d.expect("too late", update, state.OperationFailed, "readiness-timeout")
	})
	// The connection broke between readiness and the end of the deploy.
	check("ready but not completed", "", func(t *testing.T, d *waitingDeploys, _, update state.DeployGenerationSelection) {
		stop := d.serve(d.worker)
		defer stop()
		time.Sleep(time.Minute)
		if err := d.ready(update, false); err != nil {
			t.Fatal(err)
		}
		time.Sleep(4*time.Minute + late)
		d.expect("after the timeout", update, state.OperationSucceeded, "")
	})
	const quick = "    health: {check: {tcp: {port: web}}, startup-timeout: 20s}\n"
	check("shorter readiness-timeout", quick+"    deploy: {strategy: {readiness-timeout: 3m}}\n", func(t *testing.T, d *waitingDeploys, _, update state.DeployGenerationSelection) {
		stop := d.serve(d.worker)
		defer stop()
		time.Sleep(3*time.Minute - 2*time.Second)
		d.expect("in time", update, state.OperationRunning, "")
		time.Sleep(late)
		d.expect("too late", update, state.OperationFailed, "readiness-timeout")
	})
	check("longer readiness-timeout", "    health: {check: {tcp: {port: web}}}\n    deploy: {strategy: {readiness-timeout: 20m}}\n", func(t *testing.T, d *waitingDeploys, _, update state.DeployGenerationSelection) {
		stop := d.serve(d.worker)
		defer stop()
		time.Sleep(20*time.Minute - 2*time.Second)
		d.expect("in time", update, state.OperationRunning, "")
		time.Sleep(late)
		d.expect("too late", update, state.OperationFailed, "readiness-timeout")
	})
	// Agents may need up to two minutes to reconnect after the server started.
	check("very short readiness-timeout", quick+"    deploy: {strategy: {readiness-timeout: 30s}}\n", func(t *testing.T, d *waitingDeploys, _, update state.DeployGenerationSelection) {
		var hold atomic.Int64
		d.worker.Store = heldStore{d.worker.Store, &hold}
		stop := d.serve(d.worker)
		defer stop()
		time.Sleep(2*time.Minute - 2*time.Second)
		d.expect("agents reconnect", update, state.OperationRunning, "")
		time.Sleep(late)
		d.expect("too late", update, state.OperationFailed, "readiness-timeout")
		next := d.submit("c", quick+"    deploy: {strategy: {readiness-timeout: 30s}}\n")
		time.Sleep(28 * time.Second)
		d.expect("next in time", next, state.OperationRunning, "")
		time.Sleep(late)
		d.expect("next too late", next, state.OperationFailed, "readiness-timeout")
		paused := d.submit("d", quick+"    deploy: {strategy: {readiness-timeout: 30s}}\n")
		time.Sleep(2*passes + 2*time.Second)
		hold.Store(int64(time.Minute))
		time.Sleep(time.Minute + 2*time.Minute - 2*time.Second)
		d.expect("agents reconnect after a pause", paused, state.OperationRunning, "")
		time.Sleep(late)
		d.expect("too late after a pause", paused, state.OperationFailed, "readiness-timeout")
	})
	// The configuration no longer names the node of the update.
	for name, node := range map[string]string{"without a node": "", "with another node": "node_other"} {
		check("server "+name, "", func(t *testing.T, d *waitingDeploys, _, update state.DeployGenerationSelection) {
			if err := d.worker.RunOnce(d.ctx); err != nil {
				t.Fatal(err)
			}
			d.worker.AgentNodeID = node
			stop := d.serve(d.worker)
			defer stop()
			time.Sleep(5*time.Minute + late)
			d.expect("too late", update, state.OperationFailed, "readiness-timeout")
		})
	}
	// Another release of the server may not accept the stored manifest.
	check("unreadable manifest", "    health: {check: {tcp: {port: web}}, startup-timeout: 10m}\n", func(t *testing.T, d *waitingDeploys, _, update state.DeployGenerationSelection) {
		if err := d.worker.RunOnce(d.ctx); err != nil {
			t.Fatal(err)
		}
		d.worker.Store = otherRelease{d.worker.Store}
		stop := d.serve(d.worker)
		defer stop()
		time.Sleep(13*time.Minute - 2*time.Second)
		d.expect("in time", update, state.OperationRunning, "")
		time.Sleep(late)
		d.expect("too late", update, state.OperationFailed, "readiness-timeout")
	})
	// Nothing could stop a version that the server runs itself, so it has no limit
	// yet. One that the manifest declares is never ignored silently.
	for name, tc := range map[string]struct {
		settings string
		admitted bool // by a server that still had the node
		status   state.OperationStatus
		cause    string
	}{
		"run by the server": {"", true, state.OperationRunning, ""},
		"declared for a server without a node": {"    health: {check: {tcp: {port: web}}}\n    deploy: {strategy: {readiness-timeout: 10m}}\n",
			false, state.OperationFailed, "agent-node-required"},
		"declared before the node was removed": {"    health: {check: {tcp: {port: web}}}\n    deploy: {strategy: {readiness-timeout: 10m}}\n",
			true, state.OperationFailed, "readiness-timeout"},
	} {
		t.Run(name, func(t *testing.T) {
			path := writeTestFile(t, "state.db", snapshot)
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()
				store, err := sqlite.Open(ctx, path)
				if err != nil {
					t.Fatal(err)
				}
				defer store.Close()
				worker, err := configureProjectDeploy(ctx, http.NewServeMux(), store, config, true, nil)
				if err != nil {
					t.Fatal(err)
				}
				d := &waitingDeploys{t: t, ctx: ctx, store: store, nodeID: fixture.nodeID}
				d.spaceID, d.projectID, _ = strings.Cut(target, "/")
				first := d.submit("a", tc.settings)
				if tc.admitted {
					if err := worker.RunOnce(ctx); err != nil {
						t.Fatal(err)
					}
				}
				worker.AgentNodeID = ""
				worker.Runtime = func(context.Context, string) (k3s.Supervisor, error) {
					return k3s.Supervisor{}, errors.New("no access to the runtime")
				}
				stop := d.serve(worker)
				defer stop()
				time.Sleep(20 * time.Minute)
				d.expect("much later", first, tc.status, tc.cause)
			})
		})
	}
}
