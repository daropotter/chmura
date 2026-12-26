package api

import (
	"strings"
	"unicode"
)

// OperationSnapshot is the public read-only view of a recorded operation.
type OperationSnapshot struct {
	OperationID  string `json:"operation-id"`
	Kind         string `json:"kind"`
	Status       string `json:"status"`
	Version      int64  `json:"version"`
	FailureCause string `json:"failure-cause,omitempty"`
	// StartProblem is what keeps the process of a deploy from starting, or what kept
	// it when the deploy ran out of time. It can change without a new version.
	StartProblem string `json:"start-problem,omitempty"`
}

// StartProblemEvent is a change of the start problem while an operation runs. An
// empty value means that the node no longer reports one.
type StartProblemEvent struct {
	StartProblem string `json:"start-problem,omitempty"`
}

// Terminal reports whether the recorded operation can advance further.
func (s OperationSnapshot) Terminal() bool {
	switch s.Status {
	case "succeeded", "failed", "canceled":
		return true
	default:
		return false
	}
}

// ValidOperationID checks that an opaque operation ID is one path segment.
func ValidOperationID(id string) bool {
	return id != "" && id != "." && id != ".." && !strings.ContainsAny(id, `/\`) &&
		strings.IndexFunc(id, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) < 0
}
