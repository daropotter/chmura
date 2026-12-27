package server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/api/agentv1"
	"github.com/daropotter/chmura/internal/engine/k3s"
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

// overdueStore holds one running deploy.
type overdueStore struct {
	DeployWorkerStore
	bound  bool
	failed *state.UnreadyDeploy
}

func (s overdueStore) GetRevision(context.Context, string, string, string) (state.Revision, error) {
	return state.Revision{Manifest: []byte("version: 1\nname: shop\napplications:\n  web:\n    source: {image: ghcr.io/acme/web@sha256:" + strings.Repeat("a", 64) +
		"}\n    ports:\n      web: {number: 80, protocol: tcp}\n    health: {check: {tcp: {port: web}}}\n")}, nil
}

func (s overdueStore) GetProcess(context.Context, string, string, string) (state.Process, error) {
	if s.bound {
		return state.Process{}, nil
	}
	return state.Process{}, state.ErrNotFound
}

func (s overdueStore) FailUnreadyDeploy(_ context.Context, request state.UnreadyDeploy) (state.Operation, bool, error) {
	*s.failed = request
	return state.Operation{}, true, nil
}

func TestAnOverdueDeployRecordsWhyItDidNotStart(t *testing.T) {
	contacts := &NodeContacts{}
	contacts.recordProblems("node_a", []state.NodeAssignment{{Version: 1, Generation: state.Generation{OperationID: "op_web"}}},
		[]*agentv1.StartProblem{{Version: 1, Cause: agentv1.StartProblemCause_START_PROBLEM_CAUSE_IMAGE_NOT_FOUND}})
	item := state.DeployWork{Project: state.Project{ID: "prj_shop", Name: "shop", SpaceID: "sp_home"}, StartVersion: 1, OperationVersion: 2,
		SlotID: "web/0", GenerationID: "op_web", NodeID: "node_a", Selection: state.RevisionSelection{ProjectID: "prj_shop", RevisionID: "rev_1", OperationID: "op_web", Version: 1}}
	for name, test := range map[string]struct {
		bound    bool
		contacts *NodeContacts
		want     state.StartProblem
	}{
		"held before its process": {false, contacts, state.ImageNotFound},
		// The heartbeat that clears the problem can come after the process.
		"process that is not ready": {true, contacts, ""},
		"nothing known":             {false, &NodeContacts{}, ""},
		"worker without contacts":   {false, nil, ""},
	} {
		t.Run(name, func(t *testing.T) {
			var failed state.UnreadyDeploy
			worker := DeployWorker{Store: overdueStore{bound: test.bound, failed: &failed}, AgentNodeID: "node_a", Contacts: test.contacts}
			ended, err := worker.endOverdue(context.Background(), item, time.Hour)
			if err != nil || !ended || failed.IdempotencyKey == "" {
				t.Fatalf("the deploy did not end: %v, %v", ended, err)
			}
			if failed.StartProblem != test.want {
				t.Fatalf("recorded %q, want %q", failed.StartProblem, test.want)
			}
		})
	}
}

func TestAnAcceptedInstanceEndsTheOwnProblem(t *testing.T) {
	contacts := &NodeContacts{}
	contacts.recordOwn("op_web", &k3s.StartProblemError{Problem: state.InsufficientCapacity})
	contacts.recordOwn("op_web", fmt.Errorf("bind the process: %w", k3s.ErrInstancePreparing))
	if got := contacts.startProblem("op_web"); got != "" {
		t.Fatalf("the node prepares a new instance, but %q still shows", got)
	}
}

// The agent of a node can record the process of a deploy that the server took over.
func TestAProcessThatSomeoneElseRecordedEndsTheOwnProblem(t *testing.T) {
	contacts := &NodeContacts{}
	contacts.recordOwn("op_web", &k3s.StartProblemError{Problem: state.ImageNotFound})
	contacts.recordOwn("op_web", errors.New("the runtime does not answer"))
	if got := contacts.startProblem("op_web"); got != state.ImageNotFound {
		t.Fatalf("an attempt that proved nothing changed the problem to %q", got)
	}
	store := &startedStore{DeployWorkerStore: overdueStore{}, contacts: contacts, operationID: "op_web"}
	if _, err := store.GetProcess(context.Background(), "prj_shop", "web/0", "op_web"); err == nil || contacts.startProblem("op_web") == "" {
		t.Fatal("no process is recorded yet, so the problem still holds")
	}
	store.DeployWorkerStore = overdueStore{bound: true}
	if _, err := store.GetProcess(context.Background(), "prj_shop", "web/0", "op_web"); err != nil || contacts.startProblem("op_web") != "" {
		t.Fatal("the problem of a process that started is still known")
	}
}

type lostCompletion struct{ overdueStore }

func (lostCompletion) CompleteDeploy(context.Context, state.DeployCompletion) (state.Operation, bool, error) {
	return state.Operation{}, false, errors.New("lost reply")
}

// The failure can be recorded although the reply is lost. The deploy is then over, so
// no later attempt can tell what the runtime said.
func TestTheServerKeepsWhyAContainerDidNotStartWithoutAReply(t *testing.T) {
	store := &startedStore{DeployWorkerStore: lostCompletion{}}
	_, _, _ = store.CompleteDeploy(context.Background(), state.DeployCompletion{StartProblem: state.ContainerNotStarted,
		Failure: &state.ProcessTerminalObservation{StartDetail: "StartError: no such file or directory"}})
	if store.failed == nil || !strings.Contains(store.failed.Detail, "no such file or directory") {
		t.Fatalf("the reason is lost: %+v", store.failed)
	}
}
