package server

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/daropotter/chmura/internal/engine/k3s"
	"github.com/daropotter/chmura/internal/state"
)

func TestWorkerTellsEachErrorOnceUntilItChanges(t *testing.T) {
	deploy := func(err error) error { return fmt.Errorf("deploy op_a: %w", err) }
	held := func(detail string) error {
		return &k3s.StartProblemError{Problem: state.InsufficientCapacity, Detail: detail}
	}
	contacts := &NodeContacts{}
	reports := passReports{contacts: contacts}
	for i, step := range []struct {
		pass error
		want string // empty when nothing new happened
	}{
		{deploy(held("first text")), "first text"},
		// The runtime words every attempt differently.
		{deploy(held("second text")), ""},
		// Between two instances a look proves nothing.
		{deploy(k3s.ErrInstanceUnavailable), ""},
		{deploy(errors.Join(held("third text"), errors.New("retire instance: forbidden"))), "forbidden"},
		{deploy(errors.New("database is busy")), "database is busy"},
		{deploy(held("fourth text")), "fourth text"},
		{nil, ""},
		{deploy(held("fifth text")), "fifth text"},
	} {
		contacts.recordOwn("op_a", step.pass)
		told := reports.next(step.pass)
		if (told != nil) != (step.want != "") {
			t.Fatalf("step %d told %v, want %q", i, told, step.want)
		}
		if told == nil {
			continue
		}
		if text := told.Error(); !strings.Contains(text, step.want) || strings.Contains(text, "\n") || !errors.Is(told, step.pass) {
			t.Fatalf("step %d told %q", i, text)
		}
	}
	contacts.clearOwn("op_a")
	if told := reports.next(deploy(k3s.ErrInstanceUnavailable)); told == nil {
		t.Fatal("an instance that is unavailable without a known problem is not told")
	}
}

// One pass covers the deploys of several projects.
func TestAKnownProblemHidesNoErrorOfAnotherDeploy(t *testing.T) {
	contacts := &NodeContacts{}
	contacts.recordOwn("op_a", &k3s.StartProblemError{Problem: state.ImageNotFound})
	reports := passReports{contacts: contacts}
	waits := fmt.Errorf("deploy op_b: %w", k3s.ErrInstanceUnavailable)
	if told := reports.next(errors.Join(fmt.Errorf("deploy op_a: %w", errors.New("database is busy")), waits)); told == nil || !strings.Contains(told.Error(), "database is busy") {
		t.Fatalf("the new error of the first deploy is lost: %v", told)
	}
	if told := reports.next(waits); told == nil {
		t.Fatal("the second deploy has no known problem, so its error is new")
	}
	if told := reports.next(fmt.Errorf("deploy op_a: %w", k3s.ErrInstanceUnavailable)); told != nil {
		t.Fatalf("a look that proved nothing is told: %v", told)
	}
}
