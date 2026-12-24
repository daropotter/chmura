package state

// NodeAssignment gives one admitted generation to one enrolled node. Version
// orders the assignments of that node and never repeats. The generation carries
// the desired intent and identifies the work, so a repeated delivery of the
// same assignment is recognizable. An assignment is desired state: it does not
// show that the node received or applied it.
type NodeAssignment struct {
	NodeID     string
	SpaceID    string
	Version    int64
	Generation Generation
	// KeepLogs is set on a retirement whose process must stop while its instance
	// stays, because its logs explain a failed start.
	KeepLogs bool
}

// AssignGenerationRequest selects a project slot's current generation and the
// node that must run it. Scope is the project ID. The caller authorizes the
// project and chooses the node.
type AssignGenerationRequest struct {
	NodeID       string
	Scope        string
	SlotID       string
	GenerationID string
}
