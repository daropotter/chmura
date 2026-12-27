package server

import (
	"bytes"
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/daropotter/chmura/internal/api/agentv1"
	"github.com/daropotter/chmura/internal/engine/k3s"
	"github.com/daropotter/chmura/internal/state"
)

// maxReportField bounds the opaque engine data one report may store.
const maxReportField = 64 << 10

const agentCompletionKey = "agent-complete-v1"

type assignmentReportStore interface {
	GetNodeAssignment(context.Context, string, int64) (state.NodeAssignment, error)
	Get(context.Context, string, string) (state.Operation, error)
	GetProcess(context.Context, string, string, string) (state.Process, error)
	RecordProcess(context.Context, state.ProcessObservation) (state.Process, bool, error)
	RecordDeployProcess(context.Context, state.DeployGenerationSelection, state.ProcessObservation) (state.Process, bool, error)
	CompleteDeploy(context.Context, state.DeployCompletion) (state.Operation, bool, error)
	RecordProcessTerminal(context.Context, state.ProcessTerminalObservation) (state.Process, bool, error)
}

// processFacts are the observations of one report. Terminal is a failure
// before first readiness, and failure is one after it.
type processFacts struct {
	process   state.ProcessObservation
	everReady bool
	terminal  *state.ProcessTerminal
	failure   *state.ProcessTerminal
}

// recordAssignmentReport stores what a node observed for its own assignment,
// completes the deploy once the process is ready or has failed to start, and
// closes the process when it failed later.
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
	recorded, err := recordStartup(ctx, store, assignment, facts)
	if err != nil || !recorded || facts.failure == nil {
		return recorded, err
	}
	_, _, err = store.RecordProcessTerminal(ctx, terminalObservation(facts.process, "agent-terminal-v1", *facts.failure))
	if errors.Is(err, state.ErrConflict) {
		return false, nil
	}
	return err == nil, err
}

// recordStartup stores the process, its first readiness or its startup failure.
func recordStartup(ctx context.Context, store assignmentReportStore, assignment state.NodeAssignment, facts processFacts) (bool, error) {
	generation := assignment.Generation
	err := applyReport(ctx, store, assignment, facts)
	if err == nil {
		return true, nil
	}
	if !errors.Is(err, state.ErrConflict) && !errors.Is(err, state.ErrNotFound) {
		return false, err
	}
	// The deploy no longer accepts facts. Repeating what is already known still succeeds.
	stored, err := store.GetProcess(ctx, generation.Scope, generation.SlotID, generation.ID)
	if errors.Is(err, state.ErrNotFound) {
		// The logs of a deploy that ran out of time are found by its process.
		observation := facts.process
		observation.IdempotencyKey = "agent-bind-v1"
		stored, _, err = store.RecordProcess(ctx, observation)
	}
	if errors.Is(err, state.ErrNotFound) || errors.Is(err, state.ErrConflict) {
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
	if operation.Kind == state.RestartOperationKind {
		return applyRestartReport(ctx, store, facts)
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
	completion := state.DeployCompletion{Selection: selection, OperationVersion: operation.Version, IdempotencyKey: agentCompletionKey}
	switch {
	case facts.everReady:
		observation.IdempotencyKey, observation.EverReady = "agent-first-readiness-v1", true
		if _, _, err := store.RecordDeployProcess(ctx, selection, observation); err != nil {
			return err
		}
	case facts.terminal != nil:
		failure := terminalObservation(observation, "agent-startup-terminal-v1", *facts.terminal)
		completion.Failure, completion.StartProblem = &failure, k3s.TerminalStartProblem(failure.Terminal)
	default:
		return nil
	}
	_, _, err = store.CompleteDeploy(ctx, completion)
	return err
}

// applyRestartReport records the process of a restarted generation. No deploy
// waits for it, so its facts are the whole outcome.
func applyRestartReport(ctx context.Context, store assignmentReportStore, facts processFacts) error {
	observation := facts.process
	observation.IdempotencyKey = "agent-bind-v1"
	if _, _, err := store.RecordProcess(ctx, observation); err != nil {
		return err
	}
	if facts.everReady {
		observation.IdempotencyKey, observation.EverReady = "agent-first-readiness-v1", true
		_, _, err := store.RecordProcess(ctx, observation)
		return err
	}
	if facts.terminal != nil {
		_, _, err := store.RecordProcessTerminal(ctx, terminalObservation(observation, "agent-startup-terminal-v1", *facts.terminal))
		return err
	}
	return nil
}

func terminalObservation(process state.ProcessObservation, key string, terminal state.ProcessTerminal) state.ProcessTerminalObservation {
	return state.ProcessTerminalObservation{Scope: process.Scope, SlotID: process.SlotID, GenerationID: process.GenerationID,
		IdempotencyKey: key, Identity: process.Identity, StartedAt: process.StartedAt, Terminal: terminal}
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
	if startup := report.GetStartupFailure(); startup != nil {
		cause := map[agentv1.StartupFailureCause]state.ProcessTerminalCause{
			agentv1.StartupFailureCause_STARTUP_FAILURE_CAUSE_RUNTIME_EXIT:  state.ProcessExited,
			agentv1.StartupFailureCause_STARTUP_FAILURE_CAUSE_TIMEOUT:       state.ProcessStartupTimeout,
			agentv1.StartupFailureCause_STARTUP_FAILURE_CAUSE_INSTANCE_LOST: state.InstanceLost,
		}[startup.GetCause()]
		if facts.terminal = decodeTerminal(started, cause, startup); facts.terminal == nil || facts.everReady {
			return invalid("requires a cause, time and evidence for a failure before first readiness")
		}
	}
	if failure := report.GetProcessFailure(); failure != nil {
		cause := map[agentv1.ProcessFailureCause]state.ProcessTerminalCause{
			agentv1.ProcessFailureCause_PROCESS_FAILURE_CAUSE_RUNTIME_EXIT:  state.ProcessExited,
			agentv1.ProcessFailureCause_PROCESS_FAILURE_CAUSE_UNHEALTHY:     state.ProcessUnhealthy,
			agentv1.ProcessFailureCause_PROCESS_FAILURE_CAUSE_INSTANCE_LOST: state.InstanceLost,
		}[failure.GetCause()]
		if facts.failure = decodeTerminal(started, cause, failure); facts.failure == nil || !facts.everReady {
			return invalid("requires a cause, time and evidence for a failure after first readiness")
		}
	}
	return facts, nil
}

// decodeTerminal returns nil for an unknown cause, an impossible time, or
// missing or oversized evidence.
func decodeTerminal(started time.Time, cause state.ProcessTerminalCause, failure interface {
	GetOccurredAt() *timestamppb.Timestamp
	GetEvidence() []byte
}) *state.ProcessTerminal {
	occurred, evidence := failure.GetOccurredAt(), failure.GetEvidence()
	if cause == "" || !occurred.IsValid() || occurred.AsTime().Before(started) || len(evidence) == 0 || len(evidence) > maxReportField {
		return nil
	}
	return &state.ProcessTerminal{Cause: cause, OccurredAt: occurred.AsTime(), Evidence: evidence}
}
