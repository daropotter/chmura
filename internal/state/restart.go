package state

import "time"

// RestartOperationKind identifies an owner-validated automatic restart intent.
// Its opaque canonical intent must also be the admitted successor's intent.
const RestartOperationKind = "restart"

// RestartAdmissionRequest appends a successor to an explicitly selected closed
// predecessor. ExpectedVersion must be positive and identify that predecessor.
// The owner verifies engine evidence, intent and scope before admission.
type RestartAdmissionRequest struct {
	GenerationRequest
	PreviousGenerationID string
}

// Restart is one consistent snapshot of an admitted, still unbound current
// successor, its running operation and the predecessor's terminal process. This
// is not execution ownership or a lease; the owner must serialize runtime actions and
// recheck currency before every step. Intent is owner-validated private data.
type Restart struct {
	Generation Generation
	Previous   Generation
	Process    Process
	Operation  Operation
}

// ProcessFailure is one run of a process that ended in a failure. StartedAt and
// FailedAt come from the node's clock, RecordedAt from the control plane's.
// EverReady tells whether the run was ready before it failed.
type ProcessFailure struct {
	StartedAt  time.Time
	FailedAt   time.Time
	RecordedAt time.Time
	EverReady  bool
}

// RestartCandidate is a node's assignment whose process failed and that no
// newer generation replaced. Failures lists its latest failed runs in a row,
// newest first, back to the deploy that started them.
type RestartCandidate struct {
	Assignment NodeAssignment
	Failures   []ProcessFailure
}

// RestartAssignedRequest replaces the failed generation of a slot on the same
// node. OperationID is new and also names the successor generation. Intent is
// the owner-validated creation intent of the successor.
type RestartAssignedRequest struct {
	NodeID               string
	Scope                string
	SlotID               string
	PreviousGenerationID string
	OperationID          string
	Intent               []byte
}
