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
