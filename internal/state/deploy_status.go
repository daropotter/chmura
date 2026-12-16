package state

// ProjectDeployStatus joins the current desired deploy to its recorded
// operation and process facts. An empty operation means no current deploy.
type ProjectDeployStatus struct {
	ProjectID       string
	RevisionID      string
	RevisionVersion int64
	Operation       OperationProgress
	Process         *DeployProcessStatus
}

// DeployProcessStatus carries retained observations without runtime identity.
type DeployProcessStatus struct {
	EverReady     bool
	TerminalCause ProcessTerminalCause
}
