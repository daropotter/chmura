package agentcmd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/daropotter/chmura/internal/api/agentv1"
	"github.com/daropotter/chmura/internal/engine/k3s"
	"github.com/daropotter/chmura/internal/state"
)

const workRetryInterval = time.Second

// nodeWork runs the node's assignments. It outlives a session: work continues
// while the agent is disconnected, and reports wait for the next session.
type nodeWork struct {
	ctx         context.Context
	supervisor  *k3s.Supervisor // nil without runtime access
	diagnostics io.Writer
	running     sync.WaitGroup

	mu      sync.Mutex
	started map[int64]context.CancelFunc
	runs    map[int64]<-chan struct{} // closed when the version's run ends
	retired map[int64]*retirement
	reports []*pendingReport
	wake    chan struct{}
	// problems tell what holds the versions whose process has not started.
	problems        map[int64]state.StartProblem
	undecided       map[int64]bool // versions that no attempt has explained yet
	problemsChanged bool           // since the last heartbeat
}

// retirement tracks one version whose process must stop. Its report has no
// answer: the server drops the version from the desired state instead, or asks
// for the removal of an instance that kept its logs.
type retirement struct {
	keepLogs bool // the instance must stay
	done     bool
	logsKept bool // the instance stays; only with done
	session  int  // the session that last carried the report
}

type pendingReport struct {
	report  *agentv1.AssignmentReport
	session int // the session that sent it last
	answer  chan bool
}

func newNodeWork(ctx context.Context, supervisor *k3s.Supervisor, diagnostics io.Writer) *nodeWork {
	return &nodeWork{ctx: ctx, supervisor: supervisor, diagnostics: diagnostics,
		started: make(map[int64]context.CancelFunc), runs: make(map[int64]<-chan struct{}),
		retired: make(map[int64]*retirement), wake: make(chan struct{}, 1),
		problems: make(map[int64]state.StartProblem), undecided: make(map[int64]bool)}
}

// apply starts newly assigned work, stops supervising work that is no longer
// assigned, and stops the processes of retired versions. Two assignments of one
// slot run side by side during an update. The server sends a restart only after
// the instance it replaces is gone.
func (w *nodeWork) apply(desired *agentv1.DesiredState) {
	w.mu.Lock()
	defer w.mu.Unlock()
	assigned := make(map[int64]bool)
	waiting := 0
	for _, assignment := range desired.GetAssignments() {
		assigned[assignment.GetVersion()] = true
	}
	for version, cancel := range w.started {
		if !assigned[version] {
			cancel()
			delete(w.started, version)
			w.problemsChanged = w.problemsChanged || w.problems[version] != ""
			delete(w.problems, version)
			delete(w.undecided, version)
		}
	}
	for _, assignment := range desired.GetAssignments() {
		if _, known := w.started[assignment.GetVersion()]; known {
			continue
		}
		ctx, cancel := context.WithCancel(w.ctx)
		w.started[assignment.GetVersion()] = cancel
		if assignment.GetRecordedProcess() == nil {
			w.undecided[assignment.GetVersion()] = true
		}
		if w.supervisor == nil {
			waiting++
			continue
		}
		done := make(chan struct{})
		w.runs[assignment.GetVersion()] = done
		w.running.Go(func() {
			defer close(done)
			w.run(ctx, assignment)
		})
	}
	retiring := make(map[int64]bool)
	for _, assignment := range desired.GetRetirements() {
		version := assignment.GetVersion()
		retiring[version] = true
		if entry := w.retired[version]; entry != nil {
			entry.keepLogs = entry.keepLogs && assignment.GetKeepLogs()
			if !entry.logsKept || entry.keepLogs {
				continue
			}
		}
		w.retired[version] = &retirement{keepLogs: assignment.GetKeepLogs()}
		if w.supervisor == nil {
			waiting++
			continue
		}
		finished := w.runs[version]
		w.running.Go(func() {
			if finished != nil {
				<-finished
			}
			w.retire(assignment)
		})
	}
	for version, entry := range w.retired {
		if entry.done && !retiring[version] {
			delete(w.retired, version)
		}
	}
	if waiting > 0 {
		fmt.Fprintf(w.diagnostics, "%d assignments are not running: start the agent with --kubeconfig to run them.\n", waiting)
	}
}

func (w *nodeWork) run(ctx context.Context, assignment *agentv1.Assignment) {
	store := newAssignedStore(w, assignment)
	selection := state.DeployGenerationSelection{ProjectID: assignment.GetProjectId(), SlotID: assignment.GetSlotId(),
		GenerationID: assignment.GetGenerationId(), OperationID: assignment.GetOperationId()}
	var last string
	for {
		err := w.supervisor.RunAssignedDeploy(ctx, store, selection)
		if err == nil || ctx.Err() != nil {
			return
		}
		if errors.Is(err, errReportRefused) {
			w.setProblem(ctx, assignment.GetVersion(), "")
			fmt.Fprintf(w.diagnostics, "Assignment %s of project %s stopped: %v.\n", selection.SlotID, selection.ProjectID, err)
			return
		}
		if errors.Is(err, k3s.ErrInstancePreparing) {
			w.setProblem(ctx, assignment.GetVersion(), "")
		}
		var held *k3s.StartProblemError
		if errors.As(err, &held) {
			w.setProblem(ctx, assignment.GetVersion(), held.Problem)
		}
		// The text about one start problem stays the same, so only a change is told.
		// A look that proved nothing is none.
		if message := err.Error(); message != last && (message != k3s.ErrInstanceUnavailable.Error() || !w.hasProblem(assignment.GetVersion())) {
			last = message
			detail := ""
			if held != nil {
				detail = fmt.Sprintf(" The runtime says: %q.", held.Detail)
			}
			fmt.Fprintf(w.diagnostics, "Assignment %s of project %s is retrying: %s.%s\n", selection.SlotID, selection.ProjectID, strings.ReplaceAll(message, "\n", "; "), detail)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(workRetryInterval):
		}
	}
}

// setProblem notes what holds a version, or nothing, for the next heartbeat. A run
// that was canceled no longer knows.
func (w *nodeWork) setProblem(ctx context.Context, version int64, problem state.StartProblem) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if ctx.Err() != nil || w.problems[version] == problem && !w.undecided[version] {
		return
	}
	delete(w.undecided, version)
	if problem == "" {
		delete(w.problems, version)
	} else {
		w.problems[version] = problem
	}
	w.problemsChanged = true
	w.signal()
}

func (w *nodeWork) hasProblem(version int64) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.problems[version] != ""
}

var startProblemCauses = map[state.StartProblem]agentv1.StartProblemCause{
	state.ImageNotFound:         agentv1.StartProblemCause_START_PROBLEM_CAUSE_IMAGE_NOT_FOUND,
	state.ImageAccessDenied:     agentv1.StartProblemCause_START_PROBLEM_CAUSE_IMAGE_ACCESS_DENIED,
	state.ImagePlatformMismatch: agentv1.StartProblemCause_START_PROBLEM_CAUSE_IMAGE_PLATFORM_MISMATCH,
	state.RegistryUnreachable:   agentv1.StartProblemCause_START_PROBLEM_CAUSE_REGISTRY_UNREACHABLE,
	state.RegistryRateLimited:   agentv1.StartProblemCause_START_PROBLEM_CAUSE_REGISTRY_RATE_LIMITED,
	state.ImagePullFailed:       agentv1.StartProblemCause_START_PROBLEM_CAUSE_IMAGE_PULL_FAILED,
	state.InsufficientCapacity:  agentv1.StartProblemCause_START_PROBLEM_CAUSE_INSUFFICIENT_CAPACITY,
	state.NodeRejected:          agentv1.StartProblemCause_START_PROBLEM_CAUSE_NODE_REJECTED,
	state.ContainerNotCreated:   agentv1.StartProblemCause_START_PROBLEM_CAUSE_CONTAINER_NOT_CREATED,
}

// heartbeat lists all current start problems, and the versions that may have one that
// this agent does not know yet. With onlyChanged it returns nil when the last heartbeat
// already did.
func (w *nodeWork) heartbeat(onlyChanged bool) *agentv1.Heartbeat {
	w.mu.Lock()
	defer w.mu.Unlock()
	if onlyChanged && !w.problemsChanged {
		return nil
	}
	w.problemsChanged = false
	heartbeat := &agentv1.Heartbeat{}
	for _, version := range slices.Sorted(maps.Keys(w.problems)) {
		heartbeat.StartProblems = append(heartbeat.StartProblems, &agentv1.StartProblem{Version: version, Cause: startProblemCauses[w.problems[version]]})
	}
	for _, version := range slices.Sorted(maps.Keys(w.undecided)) {
		heartbeat.StartProblems = append(heartbeat.StartProblems, &agentv1.StartProblem{Version: version})
	}
	return heartbeat
}

// retire deletes the instance of one retired version, or only stops its process
// when the logs must stay, and reports once that is done. It repeats until then,
// so it survives an unreachable k3s API.
func (w *nodeWork) retire(assignment *agentv1.Assignment) {
	generation := assignedGeneration(assignment)
	retirer := k3s.Retirer{Client: w.supervisor.Resolver.Client}
	// A creation request that was canceled on this side can still take effect,
	// so one look does not prove that a never observed instance is absent.
	confirmed, possible := assignment.GetRecordedProcess() != nil, true
	var last string
	for {
		var stopped, absent bool
		var err error
		if possible && w.mustKeepLogs(assignment.GetVersion()) {
			var result k3s.StopResult
			result, err = retirer.StopDeploy(w.ctx, generation)
			stopped, absent = result.Stopped, result.Absent
			if errors.Is(err, k3s.ErrStopRefused) {
				possible = false
				fmt.Fprintf(w.diagnostics, "The failed version of %s in project %s is removed with its logs: %v.\n", generation.SlotID, generation.Scope, err)
				continue
			}
		} else {
			var result k3s.RetirementResult
			result, err = retirer.EnsureDeploy(w.ctx, generation)
			absent = result.Absent
		}
		if w.ctx.Err() != nil {
			return
		}
		if err == nil && stopped && w.finishRetirement(assignment.GetVersion(), true) {
			return
		}
		if err == nil && absent {
			if confirmed {
				w.finishRetirement(assignment.GetVersion(), false)
				return
			}
			confirmed = true
		}
		if err != nil && err.Error() != last {
			last = err.Error()
			fmt.Fprintf(w.diagnostics, "Stopping an earlier version of %s in project %s is retrying: %v.\n", generation.SlotID, generation.Scope, err)
		}
		select {
		case <-w.ctx.Done():
			return
		case <-time.After(workRetryInterval):
		}
	}
}

func (w *nodeWork) mustKeepLogs(version int64) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.retired[version].keepLogs
}

// finishRetirement lets the next report state the outcome. It refuses to keep an
// instance that the server gave up in the meantime.
func (w *nodeWork) finishRetirement(version int64, logsKept bool) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	entry := w.retired[version]
	if logsKept && !entry.keepLogs {
		return false
	}
	entry.done, entry.logsKept = true, logsKept
	w.signal()
	return true
}

// unsentRetirements returns the reports about stopped versions that the given
// session has not carried yet.
func (w *nodeWork) unsentRetirements(session int) []*agentv1.RetirementReport {
	w.mu.Lock()
	defer w.mu.Unlock()
	var reports []*agentv1.RetirementReport
	for version, entry := range w.retired {
		if entry.done && entry.session != session {
			entry.session = session
			reports = append(reports, &agentv1.RetirementReport{Version: version, LogsKept: entry.logsKept})
		}
	}
	return reports
}

// signal tells the current session that a report is waiting.
func (w *nodeWork) signal() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// queue hands a report to the current or next session, after the earlier ones.
func (w *nodeWork) queue(report *agentv1.AssignmentReport) *pendingReport {
	pending := &pendingReport{report: report, answer: make(chan bool, 1)}
	w.mu.Lock()
	w.reports = append(w.reports, pending)
	w.mu.Unlock()
	w.signal()
	return pending
}

// send queues a report and waits until the control plane answers it, across
// as many sessions as that takes.
func (w *nodeWork) send(ctx context.Context, report *agentv1.AssignmentReport) (bool, error) {
	pending := w.queue(report)
	select {
	case recorded := <-pending.answer:
		return recorded, nil
	case <-ctx.Done():
		w.mu.Lock()
		defer w.mu.Unlock()
		w.reports = slices.DeleteFunc(w.reports, func(other *pendingReport) bool { return other == pending })
		return false, ctx.Err()
	}
}

// unsent returns the reports that the given session has not carried yet.
// Sessions are numbered from 1.
func (w *nodeWork) unsent(session int) []*agentv1.AssignmentReport {
	w.mu.Lock()
	defer w.mu.Unlock()
	var reports []*agentv1.AssignmentReport
	for _, pending := range w.reports {
		if pending.session != session {
			pending.session = session
			reports = append(reports, pending.report)
		}
	}
	return reports
}

func (w *nodeWork) answered(session int, result *agentv1.AssignmentReportResult) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for i, pending := range w.reports {
		if pending.session == session && pending.report.GetVersion() == result.GetVersion() {
			pending.answer <- result.GetRecorded()
			w.reports = slices.Delete(w.reports, i, i+1)
			return
		}
	}
}

var errReportRefused = errors.New("the installation refused the reported process because the assignment is obsolete or already bound")

// assignedStore presents one assignment to the k3s engine. It keeps the facts
// that the control plane recorded or that this agent observed, and turns new
// ones into reports. Only one run uses it at a time.
type assignedStore struct {
	work       *nodeWork
	version    int64
	generation state.Generation
	process    *state.Process
}

func assignedGeneration(assignment *agentv1.Assignment) state.Generation {
	return state.Generation{Scope: assignment.GetProjectId(), SlotID: assignment.GetSlotId(), ID: assignment.GetGenerationId(),
		OperationID: assignment.GetOperationId(), Version: 1, Intent: assignment.GetIntent()}
}

func newAssignedStore(work *nodeWork, assignment *agentv1.Assignment) *assignedStore {
	store := &assignedStore{work: work, version: assignment.GetVersion(), generation: assignedGeneration(assignment)}
	if recorded := assignment.GetRecordedProcess(); recorded != nil {
		store.process = store.newProcess(recorded.GetIdentity(), recorded.GetStartedAt().AsTime(), recorded.GetEverReady())
		if recorded.GetFailed() {
			store.process.Terminal = &state.ProcessTerminal{}
		}
	}
	return store
}

func (s *assignedStore) newProcess(identity []byte, started time.Time, ready bool) *state.Process {
	return &state.Process{Scope: s.generation.Scope, SlotID: s.generation.SlotID, GenerationID: s.generation.ID,
		Identity: identity, StartedAt: started, EverReady: ready}
}

func (s *assignedStore) GetCurrentDeployGeneration(ctx context.Context, _ state.DeployGenerationSelection) (state.Generation, error) {
	return s.generation, ctx.Err()
}

func (s *assignedStore) CurrentGeneration(ctx context.Context, _, _ string) (state.Generation, error) {
	return s.generation, ctx.Err()
}

func (s *assignedStore) GetProcess(ctx context.Context, _, _, _ string) (state.Process, error) {
	if s.process == nil {
		return state.Process{}, errors.Join(ctx.Err(), state.ErrNotFound)
	}
	return *s.process, ctx.Err()
}

func (s *assignedStore) RecordDeployProcess(ctx context.Context, _ state.DeployGenerationSelection, observed state.ProcessObservation) (state.Process, bool, error) {
	report := &agentv1.AssignmentReport{Version: s.version, ProcessIdentity: observed.Identity,
		StartedAt: timestamppb.New(observed.StartedAt), EverReady: observed.EverReady}
	if !observed.EverReady {
		// The startup clock already runs, so readiness checks must not wait for
		// the server. The report that decides the deploy repeats these facts and
		// is refused if the server cannot accept them.
		s.work.queue(report)
		s.work.setProblem(ctx, s.version, "")
	} else if err := s.report(ctx, report); err != nil {
		return state.Process{}, false, err
	}
	s.process = s.newProcess(observed.Identity, observed.StartedAt, observed.EverReady)
	return *s.process, true, nil
}

func (s *assignedStore) RecordTerminal(ctx context.Context, failure state.ProcessTerminalObservation) error {
	report := &agentv1.AssignmentReport{Version: s.version, ProcessIdentity: failure.Identity, StartedAt: timestamppb.New(failure.StartedAt)}
	occurred, evidence := timestamppb.New(failure.Terminal.OccurredAt), failure.Terminal.Evidence
	if s.process != nil && s.process.EverReady {
		cause := agentv1.ProcessFailureCause_PROCESS_FAILURE_CAUSE_RUNTIME_EXIT
		switch failure.Terminal.Cause {
		case state.ProcessUnhealthy:
			cause = agentv1.ProcessFailureCause_PROCESS_FAILURE_CAUSE_UNHEALTHY
		case state.InstanceLost:
			cause = agentv1.ProcessFailureCause_PROCESS_FAILURE_CAUSE_INSTANCE_LOST
		}
		report.EverReady = true
		report.ProcessFailure = &agentv1.ProcessFailure{Cause: cause, OccurredAt: occurred, Evidence: evidence}
	} else {
		cause := agentv1.StartupFailureCause_STARTUP_FAILURE_CAUSE_RUNTIME_EXIT
		switch failure.Terminal.Cause {
		case state.ProcessStartupTimeout:
			cause = agentv1.StartupFailureCause_STARTUP_FAILURE_CAUSE_TIMEOUT
		case state.InstanceLost:
			cause = agentv1.StartupFailureCause_STARTUP_FAILURE_CAUSE_INSTANCE_LOST
		}
		report.StartupFailure = &agentv1.StartupFailure{Cause: cause, OccurredAt: occurred, Evidence: evidence}
	}
	// The answer can get lost, and the server no longer lists a failed version.
	if problem := k3s.TerminalStartProblem(failure.Terminal); problem != "" {
		fmt.Fprintf(s.work.diagnostics, "Assignment %s of project %s did not start: %s. The runtime says: %q.\n", s.generation.SlotID, s.generation.Scope, problem, failure.StartDetail)
	}
	if err := s.report(ctx, report); err != nil {
		return err
	}
	s.process.Terminal = &failure.Terminal
	return nil
}

func (s *assignedStore) report(ctx context.Context, report *agentv1.AssignmentReport) error {
	recorded, err := s.work.send(ctx, report)
	if err != nil {
		return err
	}
	if !recorded {
		return errReportRefused
	}
	return nil
}
