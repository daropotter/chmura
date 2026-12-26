package server

import (
	"errors"
	"fmt"
	"strings"

	"github.com/daropotter/chmura/internal/engine/k3s"
)

// deployError is a failure of one deploy in a pass of the worker.
type deployError struct {
	operationID string
	err         error
}

func (e deployError) Error() string { return "deploy " + e.operationID + ": " + e.err.Error() }
func (e deployError) Unwrap() error { return e.err }

// passReports picks what is new in the errors of the worker's passes. A deploy that
// waits fails the same way in each of them, about once a second.
type passReports struct {
	contacts *NodeContacts
	last     map[string]string // what was told last by operation
}

type toldError struct {
	error
	text string
}

func (e toldError) Error() string { return e.text }
func (e toldError) Unwrap() error { return e.error }

// next returns the errors of one pass that were not told last, at most one for each
// deploy and one for everything else.
func (r *passReports) next(pass error) []error {
	var order []string
	failures := make(map[string][]error)
	for _, err := range separate(pass) {
		var failed deployError
		errors.As(err, &failed)
		if failures[failed.operationID] == nil {
			order = append(order, failed.operationID)
		}
		failures[failed.operationID] = append(failures[failed.operationID], err)
	}
	last := make(map[string]string)
	var told []error
	for _, operationID := range order {
		err := errors.Join(failures[operationID]...)
		text := strings.ReplaceAll(err.Error(), "\n", "; ")
		last[operationID] = r.last[operationID]
		// Between two instances a look proves nothing, so a known problem still holds.
		unproved := deployError{operationID, k3s.ErrInstanceUnavailable}.Error()
		if text == last[operationID] || text == unproved && r.contacts.startProblem(operationID) != "" {
			continue
		}
		last[operationID] = text
		// The runtime's own text differs in every attempt, so it is no change by itself.
		var held *k3s.StartProblemError
		if errors.As(err, &held) {
			text = fmt.Sprintf("%s. The runtime says about the start: %q", text, held.Detail)
		}
		told = append(told, toldError{err, text})
	}
	r.last = last
	return told
}

// separate returns the errors that one pass joined.
func separate(err error) []error {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		return joined.Unwrap()
	}
	if err == nil {
		return nil
	}
	return []error{err}
}
