package server

import (
	"strings"
	"testing"

	"github.com/daropotter/chmura/internal/api/agentv1"
	"github.com/daropotter/chmura/internal/state"
)

func TestANodeDescribesOnlyItsOwnAssignments(t *testing.T) {
	var contacts NodeContacts
	own := []state.NodeAssignment{{Version: 4, Generation: state.Generation{OperationID: "op_own"}}, {Version: 5, Generation: state.Generation{OperationID: "op_other"}}}
	missing := agentv1.StartProblemCause_START_PROBLEM_CAUSE_IMAGE_NOT_FOUND
	contacts.recordProblems("node_a", own, []*agentv1.StartProblem{{Version: 4, Cause: missing}, {Version: 5, Cause: missing}, {Version: 9, Cause: missing}})
	contacts.recordProblems("node_b", nil, []*agentv1.StartProblem{{Version: 4, Cause: missing}})
	if got := contacts.startProblem("op_own"); got != state.ImageNotFound {
		t.Fatalf("problem of the own assignment = %q", got)
	}
	if listed := len(contacts.problems["node_a"]) + len(contacts.problems["node_b"]); listed != 2 {
		t.Fatalf("the server holds %d problems, want 2", listed)
	}
	// An agent that has not looked at a version yet leaves what is known.
	unspecified := agentv1.StartProblemCause_START_PROBLEM_CAUSE_UNSPECIFIED
	contacts.recordProblems("node_a", own, []*agentv1.StartProblem{{Version: 4, Cause: unspecified}})
	if own, other := contacts.startProblem("op_own"), contacts.startProblem("op_other"); own != state.ImageNotFound || other != "" {
		t.Fatalf("problems after an agent that knows nothing: %q, %q", own, other)
	}
	// A newer agent may send a cause that this server does not know. It replaces the
	// known one all the same, and so does its absence.
	contacts.recordProblems("node_a", own, []*agentv1.StartProblem{{Version: 4, Cause: 999}})
	if got := contacts.startProblem("op_own") + contacts.startProblem("op_other"); got != "" {
		t.Fatalf("a replaced problem is still known: %q", got)
	}
}

func TestEveryStartProblemOfTheProtocolHasItsName(t *testing.T) {
	for number, name := range agentv1.StartProblemCause_name {
		if number == 0 {
			continue
		}
		want := strings.ToLower(strings.ReplaceAll(strings.TrimPrefix(name, "START_PROBLEM_CAUSE_"), "_", "-"))
		if got := startProblems[agentv1.StartProblemCause(number)]; string(got) != want {
			t.Errorf("%s is %q, want %q", name, got, want)
		}
	}
}

func TestStatusShowsAStartProblemOnlyWhileAVersionWaits(t *testing.T) {
	contacts := &NodeContacts{}
	contacts.recordProblems("node_a", []state.NodeAssignment{{Version: 1, Generation: state.Generation{OperationID: "op_run"}}},
		[]*agentv1.StartProblem{{Version: 1, Cause: agentv1.StartProblemCause_START_PROBLEM_CAUSE_IMAGE_NOT_FOUND}})
	started := &state.DeployProcessStatus{}
	for name, test := range map[string]struct {
		status  state.OperationStatus
		process *state.DeployProcessStatus
		run     string
		want    string
	}{
		"waiting deploy":              {state.OperationRunning, nil, "op_run", "image-not-found"},
		"started process":             {state.OperationRunning, started, "op_run", ""},
		"restart of a working one":    {state.OperationSucceeded, nil, "op_run", "image-not-found"},
		"failed deploy":               {state.OperationFailed, nil, "op_run", ""},
		"other run":                   {state.OperationRunning, nil, "op_else", ""},
		"deploy that no node has yet": {state.OperationPending, nil, "", ""},
	} {
		snapshot := projectStatusSnapshot(state.ProjectDeployStatus{ProjectID: "prj", Operation: state.OperationProgress{ID: "op_deploy", Status: test.status},
			Process: test.process, RunID: test.run, Earlier: []state.EarlierVersionStatus{{Process: test.process, RunID: test.run}}}, contacts)
		if got := snapshot.Deployment.StartProblem; got != test.want {
			t.Errorf("%s: %q, want %q", name, got, test.want)
		}
		if got := snapshot.EarlierVersions[0].StartProblem; test.status != state.OperationFailed && got != test.want {
			t.Errorf("%s, earlier version: %q, want %q", name, got, test.want)
		}
	}
}
