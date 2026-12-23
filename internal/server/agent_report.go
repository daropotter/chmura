package server

import (
	"bytes"
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/daropotter/chmura/internal/api/agentv1"
	"github.com/daropotter/chmura/internal/state"
)

// maxReportField bounds the opaque engine data one report may store.
const maxReportField = 64 << 10

type assignmentReportStore interface {
	GetNodeAssignment(context.Context, string, int64) (state.NodeAssignment, error)
	Get(context.Context, string, string) (state.Operation, error)
	GetProcess(context.Context, string, string, string) (state.Process, error)
	RecordDeployProcess(context.Context, state.DeployGenerationSelection, state.ProcessObservation) (state.Process, bool, error)
	CompleteDeploy(context.Context, state.DeployCompletion) (state.Operation, bool, error)
}

// processFacts are the observations of one report. Terminal is a failure
// before first readiness.
type processFacts struct {
	process   state.ProcessObservation
	everReady bool
	terminal  *state.ProcessTerminal
}

// recordAssignmentReport stores what a node observed for its own assignment
// and completes the deploy once the process is ready or has failed to start.
// Every step is idempotent, so an interrupted report is safe to repeat. The
// boolean tells whether the server holds the reported facts. An error means
// that the report could not be decided and must be sent again.
func recordAssignmentReport(ctx context.Context, store assignmentReportStore, nodeID string, report *agentv1.AssignmentReport) (bool, error) {
	facts, err := decodeReport(report)
	if err != nil {
		return false, err
	}
	assignment, err := store.GetNodeAssignment(ctx, nodeID, report.GetVersion())
	if errors.Is(err, state.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	generation := assignment.Generation
	facts.process.Scope, facts.process.SlotID, facts.process.GenerationID = generation.Scope, generation.SlotID, generation.ID
	err = applyReport(ctx, store, assignment, facts)
	if err == nil {
		return true, nil
	}
	if !errors.Is(err, state.ErrConflict) && !errors.Is(err, state.ErrNotFound) {
		return false, err
	}
	// The deploy no longer accepts facts. Repeating what is already known still succeeds.
	stored, err := store.GetProcess(ctx, generation.Scope, generation.SlotID, generation.ID)
	if errors.Is(err, state.ErrNotFound) {
		return false, nil
	}
	return err == nil && facts.heldBy(stored), err
}

func applyReport(ctx context.Context, store assignmentReportStore, assignment state.NodeAssignment, facts processFacts) error {
	generation := assignment.Generation
	operation, err := store.Get(ctx, generation.Scope, generation.OperationID)
	if err != nil {
		return err
	}
	if operation.Status != state.OperationRunning {
		return state.ErrConflict
	}
	selection := state.DeployGenerationSelection{SpaceID: assignment.SpaceID, ProjectID: generation.Scope, SlotID: generation.SlotID,
		GenerationID: generation.ID, OperationID: generation.OperationID}
	observation := facts.process
	observation.IdempotencyKey = "agent-bind-v1"
	if _, _, err := store.RecordDeployProcess(ctx, selection, observation); err != nil {
		return err
	}
	completion := state.DeployCompletion{Selection: selection, OperationVersion: operation.Version, IdempotencyKey: "agent-complete-v1"}
	switch {
	case facts.everReady:
		observation.IdempotencyKey, observation.EverReady = "agent-first-readiness-v1", true
		if _, _, err := store.RecordDeployProcess(ctx, selection, observation); err != nil {
			return err
		}
	case facts.terminal != nil:
		completion.Failure = &state.ProcessTerminalObservation{Scope: observation.Scope, SlotID: observation.SlotID, GenerationID: observation.GenerationID,
			IdempotencyKey: "agent-startup-terminal-v1", Identity: observation.Identity, StartedAt: observation.StartedAt, Terminal: *facts.terminal}
	default:
		return nil
	}
	_, _, err = store.CompleteDeploy(ctx, completion)
	return err
}

func (f processFacts) heldBy(stored state.Process) bool {
	if !bytes.Equal(stored.Identity, f.process.Identity) || !stored.StartedAt.Equal(f.process.StartedAt) || f.everReady && !stored.EverReady {
		return false
	}
	return f.terminal == nil || stored.Terminal != nil && stored.Terminal.Cause == f.terminal.Cause &&
		stored.Terminal.OccurredAt.Equal(f.terminal.OccurredAt) && bytes.Equal(stored.Terminal.Evidence, f.terminal.Evidence)
}

func decodeReport(report *agentv1.AssignmentReport) (processFacts, error) {
	invalid := func(message string) (processFacts, error) {
		return processFacts{}, status.Error(codes.InvalidArgument, "assignment report "+message)
	}
	if len(report.GetProcessIdentity()) == 0 || len(report.GetProcessIdentity()) > maxReportField || !report.GetStartedAt().IsValid() {
		return invalid("requires a process identity and start time")
	}
	started := report.GetStartedAt().AsTime()
	facts := processFacts{everReady: report.GetEverReady(), process: state.ProcessObservation{Identity: report.GetProcessIdentity(), StartedAt: started}}
	failure := report.GetStartupFailure()
	if failure == nil {
		return facts, nil
	}
	cause, known := map[agentv1.StartupFailureCause]state.ProcessTerminalCause{
		agentv1.StartupFailureCause_STARTUP_FAILURE_CAUSE_RUNTIME_EXIT: state.ProcessExited,
		agentv1.StartupFailureCause_STARTUP_FAILURE_CAUSE_TIMEOUT:      state.ProcessStartupTimeout,
	}[failure.GetCause()]
	occurred := failure.GetOccurredAt()
	if !known || facts.everReady || !occurred.IsValid() || occurred.AsTime().Before(started) ||
		len(failure.GetEvidence()) == 0 || len(failure.GetEvidence()) > maxReportField {
		return invalid("requires a cause, time and evidence for a failure before first readiness")
	}
	facts.terminal = &state.ProcessTerminal{Cause: cause, OccurredAt: occurred.AsTime(), Evidence: failure.GetEvidence()}
	return facts, nil
}
