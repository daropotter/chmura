package state

// ProjectDeployStatus joins the current desired deploy to its recorded
// operation and process facts. An empty operation means no current deploy.
type ProjectDeployStatus struct {
	ProjectID       string
	RevisionID      string
	RevisionVersion int64
	Operation       OperationProgress
	Process         *DeployProcessStatus
	// Restarts counts the restarts since the deploy. Process describes the latest one.
	Restarts int64
	// Earlier lists the versions of earlier deploys that are still in place.
	Earlier []EarlierVersionStatus
}

// EarlierVersionStatus describes a version that was ready and that its slot
// keeps, because no newer version of that slot has become ready.
type EarlierVersionStatus struct {
	SlotID          string
	RevisionID      string
	RevisionVersion int64
	// Restarts counts the restarts since its deploy. Process describes the latest one.
	Restarts int64
	Process  *DeployProcessStatus
}

// DeployProcessStatus carries retained observations without runtime identity.
type DeployProcessStatus struct {
	EverReady     bool
	TerminalCause ProcessTerminalCause
}
