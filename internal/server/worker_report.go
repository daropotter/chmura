package server

import (
	"errors"
	"fmt"
	"strings"

	"github.com/daropotter/chmura/internal/engine/k3s"
)

// passReports picks what is new in the errors of the worker's passes. A deploy that
// waits fails the same way in each of them, about once a second.
type passReports struct {
	contacts *NodeContacts
	last     string
}

type toldError struct {
	error
	text string
}

func (e toldError) Error() string { return e.text }
func (e toldError) Unwrap() error { return e.error }

// next returns the error to tell, or nil when it is the one that was told last. The
// runtime's own text about a start problem differs in every attempt, so it is added
// but does not count as a change.
func (r *passReports) next(err error) error {
	if err == nil {
		r.last = ""
		return nil
	}
	text := strings.ReplaceAll(err.Error(), "\n", "; ")
	var held *k3s.StartProblemError
	if errors.As(err, &held) {
		if text == r.last {
			return nil
		}
		r.last = text
		return toldError{err, fmt.Sprintf("%s. The runtime says about the start: %q", text, held.Detail)}
	}
	// Between two instances a look proves nothing, so the known problem of that deploy
	// still holds. An error of several deploys names no operation here and is told.
	operationID, unproved := strings.CutSuffix(strings.TrimPrefix(text, "deploy "), ": "+k3s.ErrInstanceUnavailable.Error())
	if text == r.last || unproved && r.contacts.startProblem(operationID) != "" {
		return nil
	}
	r.last = text
	return toldError{err, text}
}
