package server

import (
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/daropotter/chmura/internal/engine/k3s"
	"github.com/daropotter/chmura/internal/state"
)

func TestWorkerTellsEachErrorOnceUntilItChanges(t *testing.T) {
	held := func(problem state.StartProblem, detail string) error {
		return &k3s.StartProblemError{Problem: problem, Detail: detail}
	}
	type pass map[string]error // by operation; an empty one is not about a deploy
	contacts := &NodeContacts{}
	reports := passReports{contacts: contacts}
	for i, step := range []struct {
		pass pass
		want []string // what each told error contains
	}{
		{pass{"op_a": held(state.InsufficientCapacity, "first text")}, []string{"first text"}},
		// The runtime words every attempt differently.
		{pass{"op_a": held(state.InsufficientCapacity, "second text")}, nil},
		// Between two instances a look proves nothing.
		{pass{"op_a": k3s.ErrInstanceUnavailable}, nil},
		{pass{"op_a": errors.Join(held(state.InsufficientCapacity, "third text"), errors.New("retire instance: forbidden"))}, []string{"forbidden"}},
		{pass{"op_a": errors.New("database is busy")}, []string{"database is busy"}},
		{pass{"op_a": held(state.InsufficientCapacity, "fourth text")}, []string{"fourth text"}},
		{nil, nil},
		{pass{"op_a": held(state.InsufficientCapacity, "fifth text")}, []string{"fifth text"}},
		// One pass covers several projects. Each deploy has its own reason and text.
		{pass{"op_a": held(state.InsufficientCapacity, "sixth text"), "op_b": held(state.ImageNotFound, "no such image")}, []string{"no such image"}},
		{pass{"op_a": k3s.ErrInstanceUnavailable, "op_b": errors.New("connection refused")}, []string{"connection refused"}},
		{pass{"op_a": errors.New("quota"), "op_b": k3s.ErrInstanceUnavailable}, []string{"quota"}},
		// Without a known problem an instance that is unavailable is worth telling.
		{pass{"op_c": k3s.ErrInstanceUnavailable, "": errors.New("list restarts")}, []string{"list restarts", "op_c"}},
		{pass{"op_c": k3s.ErrInstanceUnavailable, "": errors.New("list restarts")}, nil},
	} {
		var failures []error
		for _, operation := range slices.Sorted(maps.Keys(step.pass)) {
			err := step.pass[operation]
			if operation != "" {
				contacts.recordOwn(operation, err)
				err = deployError{operation, err}
			}
			failures = append(failures, err)
		}
		told := reports.next(errors.Join(failures...))
		if len(told) != len(step.want) {
			t.Fatalf("step %d told %v, want %q", i, told, step.want)
		}
		for n, err := range told {
			if text := err.Error(); !strings.Contains(text, step.want[n]) || strings.Contains(text, "\n") {
				t.Errorf("step %d told %q, want %q", i, text, step.want[n])
			}
		}
	}
}

func TestTwoErrorsOfOneDeployAreToldTogether(t *testing.T) {
	reports := passReports{}
	busy := errors.New("database is busy")
	pass := errors.Join(deployError{"op_a", busy}, deployError{"op_a", errors.New("runtime is away")})
	if told := reports.next(pass); len(told) != 1 || !errors.Is(told[0], busy) || !strings.Contains(told[0].Error(), "runtime is away") {
		t.Fatalf("told %v", told)
	}
	if told := reports.next(pass); len(told) != 0 {
		t.Fatalf("told again: %v", told)
	}
}
