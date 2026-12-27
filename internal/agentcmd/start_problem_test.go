package agentcmd

import (
	"context"
	"io"
	"maps"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"

	"github.com/daropotter/chmura/internal/api/agentv1"
	"github.com/daropotter/chmura/internal/state"
)

func TestEveryStartProblemHasItsCauseInTheProtocol(t *testing.T) {
	if len(startProblemCauses) != len(agentv1.StartProblemCause_name)-1 {
		t.Fatalf("%d of %d causes are used", len(startProblemCauses), len(agentv1.StartProblemCause_name)-1)
	}
	for problem, cause := range startProblemCauses {
		if want := "START_PROBLEM_CAUSE_" + strings.ToUpper(strings.ReplaceAll(string(problem), "-", "_")); cause.String() != want {
			t.Errorf("%s is sent as %s", problem, cause)
		}
	}
}

func TestAHeartbeatListsTheCurrentStartProblems(t *testing.T) {
	work := newNodeWork(context.Background(), nil, io.Discard)
	run, cancel := context.WithCancel(context.Background())
	defer cancel()
	process := &agentv1.RecordedProcess{}
	work.apply(&agentv1.DesiredState{Assignments: []*agentv1.Assignment{{Version: 1}, {Version: 2}, {Version: 3}, {Version: 4, RecordedProcess: process}}})
	const unknown = agentv1.StartProblemCause_START_PROBLEM_CAUSE_UNSPECIFIED
	expect := func(moment string, heartbeat *agentv1.Heartbeat, want map[int64]agentv1.StartProblemCause) {
		t.Helper()
		got := make(map[int64]agentv1.StartProblemCause)
		for _, problem := range heartbeat.GetStartProblems() {
			got[problem.GetVersion()] = problem.GetCause()
		}
		if !maps.Equal(got, want) {
			t.Fatalf("%s: %v, want %v", moment, got, want)
		}
	}
	// Version 4 has a process. The agent has not looked at the others yet.
	expect("before the first look", work.heartbeat(false), map[int64]agentv1.StartProblemCause{1: unknown, 2: unknown, 3: unknown})
	work.setProblem(run, 1, state.NodeRejected)
	work.setProblem(run, 2, state.ImageNotFound)
	work.setProblem(run, 3, "")
	listed := map[int64]agentv1.StartProblemCause{1: startProblemCauses[state.NodeRejected], 2: startProblemCauses[state.ImageNotFound]}
	expect("after the first look", work.heartbeat(true), listed)
	work.setProblem(run, 1, state.NodeRejected) // nothing new
	if work.heartbeat(true) != nil {
		t.Fatal("the same problems are sent again before the next regular heartbeat")
	}
	expect("regular heartbeat", work.heartbeat(false), listed)
	// The version leaves the node. Its run ends later and must not bring it back.
	work.apply(&agentv1.DesiredState{Assignments: []*agentv1.Assignment{{Version: 1}}})
	cancel()
	work.setProblem(run, 2, state.ImageNotFound)
	delete(listed, 2)
	expect("after a version left", work.heartbeat(true), listed)
}

// lateSession is a server whose first desired state takes a while.
type lateSession struct {
	agentv1.AgentServiceClient
	grpc.ClientStream
	ctx   context.Context
	delay time.Duration
	sent  chan *agentv1.SessionRequest
}

func (s *lateSession) Session(context.Context, ...grpc.CallOption) (grpc.BidiStreamingClient[agentv1.SessionRequest, agentv1.SessionResponse], error) {
	return s, nil
}

func (s *lateSession) Send(request *agentv1.SessionRequest) error {
	s.sent <- request
	return nil
}

func (s *lateSession) Recv() (*agentv1.SessionResponse, error) {
	select {
	case <-time.After(s.delay):
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
	s.delay = time.Hour
	return &agentv1.SessionResponse{Message: &agentv1.SessionResponse_DesiredState{DesiredState: &agentv1.DesiredState{Assignments: []*agentv1.Assignment{{Version: 7}}}}}, nil
}

// An empty list would tell the server that no version has a problem.
func TestARestartedAgentListsNothingBeforeItKnowsItsVersions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		stream := &lateSession{ctx: ctx, delay: 25 * time.Second, sent: make(chan *agentv1.SessionRequest, 10)}
		done := make(chan error, 1)
		go func() { done <- runSession(ctx, stream, 10*time.Second, newNodeWork(ctx, nil, io.Discard), 1) }()
		first := <-stream.sent
		if problems := first.GetHeartbeat().GetStartProblems(); len(problems) != 1 || problems[0].GetVersion() != 7 {
			t.Fatalf("the first heartbeat does not name the version that the agent has not looked at: %v", first)
		}
		cancel()
		<-done
	})
}

// The server can fail the deploy although its answer gets lost. It then no longer lists
// the version, so the agent stops waiting and never gets another chance.
func TestTheAgentTellsWhyAContainerDidNotStartWithoutAnAnswer(t *testing.T) {
	var diagnostics strings.Builder
	work := newNodeWork(context.Background(), nil, &diagnostics)
	store := newAssignedStore(work, &agentv1.Assignment{Version: 1, ProjectId: "prj_shop", SlotId: "web/0", RecordedProcess: &agentv1.RecordedProcess{}})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := store.RecordTerminal(ctx, state.ProcessTerminalObservation{StartDetail: "StartError: no such file or directory",
		Terminal: state.ProcessTerminal{Cause: state.ProcessExited, Evidence: []byte(`{"version":1,"engine":"k3s","runtime-exit":{"reason":"StartError"}}`)}})
	if err == nil || !strings.Contains(diagnostics.String(), "no such file or directory") {
		t.Fatalf("error %v, output %q", err, diagnostics.String())
	}
}
