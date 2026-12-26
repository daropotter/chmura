package api

// ProjectStatus is the recorded deploy status of an existing project.
type ProjectStatus struct {
	ProjectID  string            `json:"project-id"`
	Deployment *DeploymentStatus `json:"deployment"`
	// EarlierVersions lists the versions of earlier deploys that are still in place.
	EarlierVersions []EarlierVersionStatus `json:"earlier-versions,omitempty"`
}

// NodeStatus tells when the server last heard from a node's agent.
type NodeStatus struct {
	NodeID string `json:"node-id"`
	// LastContactSeconds is the time since then. It is nil when there was no
	// contact since the server started.
	LastContactSeconds *int64 `json:"last-contact-seconds"`
}

// EarlierVersionStatus describes a version that the project keeps, because no
// newer version has become ready or because no node was told to stop it. Its slot
// differs from the current deploy's when that deploy renamed the application.
type EarlierVersionStatus struct {
	Slot            string               `json:"slot"`
	RevisionID      string               `json:"revision-id"`
	RevisionVersion int64                `json:"revision-version"`
	Process         *DeployProcessStatus `json:"process"`
	Restarts        int64                `json:"restarts"`
	// StartProblem is the same as in DeploymentStatus.
	StartProblem string      `json:"start-problem,omitempty"`
	Node         *NodeStatus `json:"node,omitempty"`
}

type DeploymentStatus struct {
	RevisionID      string               `json:"revision-id"`
	RevisionVersion int64                `json:"revision-version"`
	Operation       OperationSnapshot    `json:"operation"`
	Process         *DeployProcessStatus `json:"process"`
	// Restarts counts the restarts since the deploy. Process describes the latest one.
	Restarts int64 `json:"restarts"`
	// StartProblem is what the node last said about why the process of the version,
	// or of its latest restart, does not start.
	StartProblem string `json:"start-problem,omitempty"`
	// Node is the node that has the version. It is nil before one is chosen.
	Node *NodeStatus `json:"node,omitempty"`
}

// DeployProcessStatus exposes historical process observations.
type DeployProcessStatus struct {
	EverReady     bool   `json:"ever-ready"`
	TerminalCause string `json:"terminal-cause,omitempty"`
}
