package api

// ProjectStatus is the recorded deploy status of an existing project.
type ProjectStatus struct {
	ProjectID  string            `json:"project-id"`
	Deployment *DeploymentStatus `json:"deployment"`
	// EarlierVersions lists the versions of earlier deploys that are still in place.
	EarlierVersions []EarlierVersionStatus `json:"earlier-versions,omitempty"`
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
