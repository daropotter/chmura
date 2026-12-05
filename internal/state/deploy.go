package state

// DeployRequest submits canonical manifest bytes for an existing project. The
// caller authorizes the project in SpaceID and validates the manifest, its
// project identity, and any secret references. The base pair is (0, "") for a
// project with no selection, or the version and ID read by the command.
type DeployRequest struct {
	SpaceID            string
	ProjectID          string
	IdempotencyKey     string
	ExpectedVersion    int64
	ExpectedRevisionID string
	Manifest           []byte
}

// DeployAcceptance pairs an accepted operation with its original desired
// revision selection. On retry, the operation reflects its current progress
// and the selection still names the revision admitted for that operation.
type DeployAcceptance struct {
	Operation Operation
	Selection RevisionSelection
}

// PendingDeploy is the stored input for planning a currently selected deploy.
// Its versions describe the read and confer no execution ownership.
type PendingDeploy struct {
	Project          Project
	ClusterID        string
	Selection        RevisionSelection
	OperationVersion int64
	Manifest         []byte
}

// DeployStart identifies a prepared deploy and the versions observed before
// attempting to start it. The caller authorizes the project in SpaceID.
type DeployStart struct {
	SpaceID          string
	ProjectID        string
	OperationID      string
	OperationVersion int64
	RevisionID       string
	RevisionVersion  int64
	IdempotencyKey   string
}
