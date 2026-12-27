package sqlite_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
)

func deployCompletionFixture(t *testing.T, store *sqlite.Store) (state.Project, state.DeployAcceptance, state.DeployCompletion, state.ProcessObservation) {
	t.Helper()
	ctx := context.Background()
	project := registeredProject(t, store, "production", "shop")
	accepted, _, err := store.AcceptDeploy(ctx, deployRequest(project, "deploy"))
	if err != nil {
		t.Fatal(err)
	}
	running, _, err := store.StartDeploy(ctx, startRequest(project, accepted, "start"))
	if err != nil {
		t.Fatal(err)
	}
	generation, _, err := store.AdmitDeployGeneration(ctx, firstDeployGeneration(project, accepted))
	if err != nil {
		t.Fatal(err)
	}
	request := state.DeployCompletion{
		Selection: state.DeployGenerationSelection{SpaceID: project.SpaceID, ProjectID: project.ID,
			SlotID: generation.SlotID, GenerationID: generation.ID, OperationID: running.ID},
		OperationVersion: running.Version, IdempotencyKey: "start",
	}
	process := state.ProcessObservation{
		Scope: project.ID, SlotID: generation.SlotID, GenerationID: generation.ID,
		IdempotencyKey: "bind", Identity: []byte("process-id"), StartedAt: time.Now().UTC(),
	}
	return project, accepted, request, process
}

func TestCompleteDeployStartupFailureCommitsBothReceipts(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	store := openStore(t, path)
	_, _, request, process := deployCompletionFixture(t, store)
	if _, _, err := store.RecordDeployProcess(ctx, request.Selection, process); err != nil {
		t.Fatal(err)
	}
	failure := terminalObservation(process, state.ProcessStartupTimeout)
	request.Failure, request.StartProblem = &failure, state.ContainerNotStarted
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TRIGGER reject_failure BEFORE INSERT ON operation_updates BEGIN SELECT RAISE(ABORT, 'receipt rejected'); END;`); err != nil {
		t.Fatal(err)
	}
	if op, changed, err := store.CompleteDeploy(ctx, request); err == nil || changed || op.ID != "" {
		t.Fatalf("failure escaped rejected receipt: %+v changed=%v error=%v", op, changed, err)
	}
	if op, err := store.Get(ctx, process.Scope, request.Selection.OperationID); err != nil || op.Status != state.OperationRunning || op.Version != request.OperationVersion {
		t.Fatalf("failure escaped rollback: %+v error=%v", op, err)
	}
	if retained, err := store.GetProcess(ctx, process.Scope, process.SlotID, process.GenerationID); err != nil || retained.Terminal != nil {
		t.Fatalf("terminal process escaped rollback: %+v error=%v", retained, err)
	}
	if _, err := db.Exec("DROP TRIGGER reject_failure"); err != nil {
		t.Fatal(err)
	}
	final, changed, err := store.CompleteDeploy(ctx, request)
	if err != nil || !changed || final.Status != state.OperationFailed || final.Version != request.OperationVersion+1 {
		t.Fatalf("failure did not commit: %+v changed=%v error=%v", final, changed, err)
	}
	if progress, err := store.GetDeployProgress(ctx, request.Selection.OperationID); err != nil || progress.StartProblem != state.ContainerNotStarted ||
		progress.FailureCause != string(state.ProcessStartupTimeout) {
		t.Fatalf("the reason of the failure is lost: %+v error=%v", progress, err)
	}
	if got, changed, err := store.CompleteDeploy(ctx, request); err != nil || changed || !bytes.Equal(got.Result, final.Result) {
		t.Fatalf("failure did not replay: %+v changed=%v error=%v", got, changed, err)
	}
	different := failure
	different.Terminal.Evidence = []byte(`{"startup-timeout":"2m"}`)
	request.Failure = &different
	if _, changed, err := store.CompleteDeploy(ctx, request); !errors.Is(err, state.ErrConflict) || changed {
		t.Fatalf("changed terminal evidence reused the failure receipt: changed=%v error=%v", changed, err)
	}
}

func TestCompleteDeployRejectsStartupFailureAfterReadinessOrSupersession(t *testing.T) {
	for _, mode := range []string{"ready", "superseded"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			store := openStore(t, filepath.Join(t.TempDir(), "state.db"))
			project, accepted, request, process := deployCompletionFixture(t, store)
			if _, _, err := store.RecordDeployProcess(ctx, request.Selection, process); err != nil {
				t.Fatal(err)
			}
			if mode == "ready" {
				recordDeployReadiness(t, store, request.Selection, process)
			} else {
				next := deployRequest(project, "next")
				next.ExpectedVersion, next.ExpectedRevisionID = accepted.Selection.Version, accepted.Selection.RevisionID
				if _, _, err := store.AcceptDeploy(ctx, next); err != nil {
					t.Fatal(err)
				}
			}
			failure := terminalObservation(process, state.ProcessExited)
			request.Failure = &failure
			if op, changed, err := store.CompleteDeploy(ctx, request); !errors.Is(err, state.ErrConflict) || changed || op.ID != "" {
				t.Fatalf("ineligible startup failed: %+v changed=%v error=%v", op, changed, err)
			}
			if retained, err := store.GetProcess(ctx, process.Scope, process.SlotID, process.GenerationID); err != nil || retained.Terminal != nil {
				t.Fatalf("ineligible startup recorded terminal evidence: %+v error=%v", retained, err)
			}
		})
	}
}

func recordDeployReadiness(t *testing.T, store *sqlite.Store, selection state.DeployGenerationSelection, process state.ProcessObservation) {
	t.Helper()
	process.IdempotencyKey, process.EverReady = "first-ready", true
	if _, _, err := store.RecordDeployProcess(context.Background(), selection, process); err != nil {
		t.Fatal(err)
	}
}

func TestCompleteDeployRequiresFirstReadinessAndReplaysAfterReopen(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	store := openStore(t, path)
	project, accepted, request, process := deployCompletionFixture(t, store)
	requireConflict := func(request state.DeployCompletion) {
		t.Helper()
		if op, changed, err := store.CompleteDeploy(ctx, request); !errors.Is(err, state.ErrConflict) || changed || op.ID != "" {
			t.Fatalf("completion conflict: %+v changed=%v error=%v", op, changed, err)
		}
	}
	requireConflict(request)
	if _, _, err := store.RecordDeployProcess(ctx, request.Selection, process); err != nil {
		t.Fatal(err)
	}
	requireConflict(request)
	recordDeployReadiness(t, store, request.Selection, process)
	unchecked := state.OperationUpdate{Scope: project.ID, OperationID: request.Selection.OperationID,
		IdempotencyKey: "finish", ExpectedVersion: request.OperationVersion, Status: state.OperationSucceeded, Result: []byte("{}")}
	if _, changed, err := store.Update(ctx, unchecked); !errors.Is(err, state.ErrConflict) || changed {
		t.Fatalf("generic progress bypassed guarded success: changed=%v error=%v", changed, err)
	}
	wrong := request
	wrong.OperationVersion++
	requireConflict(wrong)
	final, changed, err := store.CompleteDeploy(ctx, request)
	if err != nil || !changed || final.ID != request.Selection.OperationID || final.Status != state.OperationSucceeded || final.Version != request.OperationVersion+1 {
		t.Fatalf("complete deploy: %+v changed=%v error=%v", final, changed, err)
	}
	var result map[string]string
	if err := json.Unmarshal(final.Result, &result); err != nil || result["slot-id"] != process.SlotID || result["generation-id"] != process.GenerationID {
		t.Fatalf("completion omitted the acknowledged generation: %s error=%v", final.Result, err)
	}
	next := deployRequest(project, "next")
	next.ExpectedVersion, next.ExpectedRevisionID = accepted.Selection.Version, accepted.Selection.RevisionID
	if _, _, err := store.AcceptDeploy(ctx, next); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = openStore(t, path)
	if got, changed, err := store.CompleteDeploy(ctx, request); err != nil || changed || got.Status != final.Status || got.Version != final.Version || !bytes.Equal(got.Result, final.Result) {
		t.Fatalf("historical completion receipt: %+v changed=%v error=%v", got, changed, err)
	}
	wrong = request
	wrong.Selection.SpaceID = "foreign-space"
	if got, changed, err := store.CompleteDeploy(ctx, wrong); !errors.Is(err, state.ErrNotFound) || changed || got.ID != "" {
		t.Fatalf("completion replay escaped its space: %+v changed=%v error=%v", got, changed, err)
	}
	wrong = request
	wrong.Selection.GenerationID = "other-generation"
	requireConflict(wrong)
	wrong = request
	wrong.IdempotencyKey = "another-finisher"
	requireConflict(wrong)
}

func TestCompleteDeployRejectsObsoleteOrTerminalProcess(t *testing.T) {
	for _, mode := range []string{"superseded revision", "superseded generation", "terminal process"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			store := openStore(t, filepath.Join(t.TempDir(), "state.db"))
			project, accepted, request, process := deployCompletionFixture(t, store)
			if _, _, err := store.RecordDeployProcess(ctx, request.Selection, process); err != nil {
				t.Fatal(err)
			}
			recordDeployReadiness(t, store, request.Selection, process)
			switch mode {
			case "superseded revision":
				next := deployRequest(project, "next")
				next.ExpectedVersion, next.ExpectedRevisionID = accepted.Selection.Version, accepted.Selection.RevisionID
				if _, _, err := store.AcceptDeploy(ctx, next); err != nil {
					t.Fatal(err)
				}
			case "superseded generation":
				next, _, err := store.Accept(ctx, state.Submission{Scope: project.ID, Kind: "rollout", IdempotencyKey: "next", Intent: []byte("{}")})
				if err != nil {
					t.Fatal(err)
				}
				if _, _, err := store.Update(ctx, progressUpdate(next, "start", state.OperationRunning, "")); err != nil {
					t.Fatal(err)
				}
				if _, _, err := store.AdmitGeneration(ctx, state.GenerationRequest{
					Scope: project.ID, SlotID: process.SlotID, ID: "successor", OperationID: next.ID,
					IdempotencyKey: "admit", ExpectedVersion: 1, Intent: []byte("{}"),
				}); err != nil {
					t.Fatal(err)
				}
			case "terminal process":
				if _, _, err := store.RecordProcessTerminal(ctx, terminalObservation(process, state.ProcessExited)); err != nil {
					t.Fatal(err)
				}
			}
			before, err := store.Get(ctx, project.ID, request.Selection.OperationID)
			if err != nil {
				t.Fatal(err)
			}
			if op, changed, err := store.CompleteDeploy(ctx, request); !errors.Is(err, state.ErrConflict) || changed || op.ID != "" {
				t.Fatalf("obsolete or terminal process completed deploy: %+v changed=%v error=%v", op, changed, err)
			}
			if op, err := store.Get(ctx, project.ID, request.Selection.OperationID); err != nil || op.Status != before.Status || op.Version != before.Version || !bytes.Equal(op.Result, before.Result) {
				t.Fatalf("rejected completion altered progress: %+v error=%v", op, err)
			}
		})
	}
}
