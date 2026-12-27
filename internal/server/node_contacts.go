package server

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/daropotter/chmura/internal/api/agentv1"
	"github.com/daropotter/chmura/internal/engine/k3s"
	"github.com/daropotter/chmura/internal/state"
)

// NodeContacts remembers when the server last heard from each node and which start
// problems the node has. It starts empty with the server and only informs people: no
// decision depends on it.
type NodeContacts struct {
	mu   sync.Mutex
	last map[string]time.Time
	// problems holds the last complete list of each node by operation. Every
	// deploy and every restart is an operation of its own.
	problems map[string]map[string]state.StartProblem
	// own holds the problems of the deploys that the server runs itself.
	own map[string]state.StartProblem
}

func (c *NodeContacts) record(nodeID string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.last == nil {
		c.last = make(map[string]time.Time)
	}
	c.last[nodeID] = time.Now()
}

// since returns the time since the last contact with a node, or false when there
// was none since the server started.
func (c *NodeContacts) since(nodeID string) (time.Duration, bool) {
	if c == nil {
		return 0, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	last, ok := c.last[nodeID]
	return elapsedBetween(last, time.Now()), ok
}

var startProblems = map[agentv1.StartProblemCause]state.StartProblem{
	agentv1.StartProblemCause_START_PROBLEM_CAUSE_IMAGE_NOT_FOUND:         state.ImageNotFound,
	agentv1.StartProblemCause_START_PROBLEM_CAUSE_IMAGE_ACCESS_DENIED:     state.ImageAccessDenied,
	agentv1.StartProblemCause_START_PROBLEM_CAUSE_IMAGE_PLATFORM_MISMATCH: state.ImagePlatformMismatch,
	agentv1.StartProblemCause_START_PROBLEM_CAUSE_REGISTRY_UNREACHABLE:    state.RegistryUnreachable,
	agentv1.StartProblemCause_START_PROBLEM_CAUSE_REGISTRY_RATE_LIMITED:   state.RegistryRateLimited,
	agentv1.StartProblemCause_START_PROBLEM_CAUSE_IMAGE_PULL_FAILED:       state.ImagePullFailed,
	agentv1.StartProblemCause_START_PROBLEM_CAUSE_INSUFFICIENT_CAPACITY:   state.InsufficientCapacity,
	agentv1.StartProblemCause_START_PROBLEM_CAUSE_NODE_REJECTED:           state.NodeRejected,
	agentv1.StartProblemCause_START_PROBLEM_CAUSE_CONTAINER_NOT_CREATED:   state.ContainerNotCreated,
}

// recordProblems replaces the start problems of a node. Assignments are those of the
// node, so it can describe no other work and only as much as it has. An unspecified
// cause means that the agent does not know yet, so what was known stays. A cause that
// this server does not know counts as no known problem.
func (c *NodeContacts) recordProblems(nodeID string, assignments []state.NodeAssignment, reported []*agentv1.StartProblem) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	problems := make(map[string]state.StartProblem)
	for _, problem := range reported {
		for _, assignment := range assignments {
			if assignment.Version != problem.GetVersion() {
				continue
			}
			run := assignment.Generation.OperationID
			cause := startProblems[problem.GetCause()]
			if problem.GetCause() == agentv1.StartProblemCause_START_PROBLEM_CAUSE_UNSPECIFIED {
				cause = c.problems[nodeID][run]
			}
			if cause != "" {
				problems[run] = cause
			}
		}
	}
	if c.problems == nil {
		c.problems = make(map[string]map[string]state.StartProblem)
	}
	c.problems[nodeID] = problems
}

// startProblem returns the last known problem of the instance that an operation
// asked for, or nothing.
func (c *NodeContacts) startProblem(operationID string) state.StartProblem {
	if c == nil {
		return ""
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, problems := range c.problems {
		if problem := problems[operationID]; problem != "" {
			return problem
		}
	}
	return c.own[operationID]
}

// recordOwn notes what an attempt of the server to run a deploy itself showed. An
// attempt that proved nothing about the instance changes nothing.
func (c *NodeContacts) recordOwn(operationID string, attempt error) {
	var held *k3s.StartProblemError
	switch {
	case c == nil:
	case errors.As(attempt, &held):
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.own == nil {
			c.own = make(map[string]state.StartProblem)
		}
		c.own[operationID] = held.Problem
	case errors.Is(attempt, k3s.ErrInstancePreparing):
		c.clearOwn(operationID)
	}
}

func (c *NodeContacts) clearOwn(operationID string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.own, operationID)
}

// keepOwn forgets the problems of all other deploys, which have ended.
func (c *NodeContacts) keepOwn(open []state.DeployWork) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	maps.DeleteFunc(c.own, func(operationID string, _ state.StartProblem) bool {
		return !slices.ContainsFunc(open, func(item state.DeployWork) bool { return item.Selection.OperationID == operationID })
	})
}

// startedStore clears the problem of a deploy once its process is recorded. The
// server then watches that process until it is ready, before its attempt ends. It
// also keeps what the runtime said if the process never started.
type startedStore struct {
	DeployWorkerStore
	contacts    *NodeContacts
	operationID string
	failed      *k3s.StartProblemError
}

func (s *startedStore) CompleteDeploy(ctx context.Context, request state.DeployCompletion) (state.Operation, bool, error) {
	// The reply can get lost, and a deploy that failed gets no further attempt. The
	// retained facts of an earlier attempt have no text.
	if request.Failure != nil && request.Failure.StartDetail != "" {
		s.failed = &k3s.StartProblemError{Problem: request.StartProblem, Detail: request.Failure.StartDetail}
	}
	return s.DeployWorkerStore.CompleteDeploy(ctx, request)
}

func (s *startedStore) RecordDeployProcess(ctx context.Context, selection state.DeployGenerationSelection, process state.ProcessObservation) (state.Process, bool, error) {
	recorded, changed, err := s.DeployWorkerStore.RecordDeployProcess(ctx, selection, process)
	if err == nil {
		s.contacts.clearOwn(s.operationID)
	}
	return recorded, changed, err
}

// GetProcess covers a process that a node's agent recorded.
func (s *startedStore) GetProcess(ctx context.Context, scope, slotID, generationID string) (state.Process, error) {
	process, err := s.DeployWorkerStore.GetProcess(ctx, scope, slotID, generationID)
	if err == nil {
		s.contacts.clearOwn(s.operationID)
	}
	return process, err
}
