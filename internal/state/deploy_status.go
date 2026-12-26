package state

// ProjectDeployStatus joins the current desired deploy to its recorded
// operation and process facts. An empty operation means no current deploy.
type ProjectDeployStatus struct {
	ProjectID       string
	RevisionID      string
	RevisionVersion int64
	Operation       OperationProgress
	// NodeID is the node that the deploy is assigned to. It is empty without one.
	NodeID  string
	Process *DeployProcessStatus
	// RunID is the operation that asked for the latest run: the deploy or a restart.
	RunID string
	// Restarts counts the restarts since the deploy. Process describes the latest one.
	Restarts int64
	// Earlier lists the versions of earlier deploys that are still in place.
	Earlier []EarlierVersionStatus
}

// EarlierVersionStatus describes a version that was ready and that the project
// keeps, because no newer version has become ready or because no node was told to
// stop it. Its slot differs from the current deploy's when that deploy renamed the
// application.
type EarlierVersionStatus struct {
	SlotID          string
	RevisionID      string
	RevisionVersion int64
	NodeID          string
	// RunID is the operation that asked for the latest run: the deploy or a restart.
	RunID string
	// Restarts counts the restarts since its deploy. Process describes the latest one.
	Restarts int64
	Process  *DeployProcessStatus
}

// DeployProcessStatus carries retained observations without runtime identity.
type DeployProcessStatus struct {
	EverReady     bool
	TerminalCause ProcessTerminalCause
}
