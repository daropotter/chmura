package agentcmd

import (
	"context"
	"io"
	"maps"
	"strings"
	"testing"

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
