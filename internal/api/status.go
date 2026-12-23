package api

// ProjectStatus is the recorded deploy status of an existing project.
type ProjectStatus struct {
	ProjectID  string            `json:"project-id"`
	Deployment *DeploymentStatus `json:"deployment"`
}

type DeploymentStatus struct {
	RevisionID      string               `json:"revision-id"`
	RevisionVersion int64                `json:"revision-version"`
	Operation       OperationSnapshot    `json:"operation"`
	Process         *DeployProcessStatus `json:"process"`
	// Restarts counts the restarts since the deploy. Process describes the latest one.
	Restarts int64 `json:"restarts"`
}

// DeployProcessStatus exposes historical process observations.
type DeployProcessStatus struct {
	EverReady     bool   `json:"ever-ready"`
	TerminalCause string `json:"terminal-cause,omitempty"`
}
