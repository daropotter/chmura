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

// DeploySuperseded is the recorded cause of a deploy that was canceled because
// the project accepted a newer one before it finished.
const DeploySuperseded = "superseded"

// DeployReadinessTimeout is the recorded cause of a deploy that ran but did not
// become ready in time, for whatever reason.
const DeployReadinessTimeout = "readiness-timeout"

// UnreadyDeploy selects a running deploy that did not become ready in time and
// the operation version to fail. The caller authorizes the target and measures
// the time. StartProblem is what held its process at the end, or empty.
type UnreadyDeploy struct {
	SpaceID          string
	Selection        RevisionSelection
	OperationVersion int64
	IdempotencyKey   string
	StartProblem     StartProblem
}

// DeployPreflightCause is a deterministic reason a deploy cannot be executed.
type DeployPreflightCause string

const (
	DeployImageDigestRequired DeployPreflightCause = "image-digest-required"
	DeployUnsupportedPlan     DeployPreflightCause = "unsupported-plan"
	// DeployAgentNodeRequired means that only the agent of a configured node can
	// run the deploy: the project already has a version to replace, or the
	// manifest declares a readiness-timeout.
	DeployAgentNodeRequired DeployPreflightCause = "agent-node-required"
)

// DeployPreflightFailure selects an accepted deployment that cannot run with
// the configured executor and the operation version to fail. The caller
// authorizes the target and verifies the cause.
type DeployPreflightFailure struct {
	SpaceID          string
	Selection        RevisionSelection
	OperationVersion int64
	IdempotencyKey   string
	Cause            DeployPreflightCause
}

// DeployGenerationRequest binds the first generation of a slot to the
// revision and running version of a guarded deploy. Generation.Intent is the
// owner's canonical execution input. A NodeID also assigns the generation to that
// enrolled node, so that an admitted generation never lacks its executor.
type DeployGenerationRequest struct {
	SpaceID          string
	RevisionID       string
	RevisionVersion  int64
	OperationVersion int64
	NodeID           string
	Generation       GenerationRequest
}

// DeployGenerationSelection identifies the authorized deploy generation.
type DeployGenerationSelection struct {
	SpaceID      string
	ProjectID    string
	SlotID       string
	GenerationID string
	OperationID  string
}

// DeployCompletion selects the single admitted slot of a running deploy and
// the operation version to complete. Failure carries owner-verified terminal
// evidence when the bound process failed to reach readiness. The caller
// authorizes the target.
type DeployCompletion struct {
	Selection        DeployGenerationSelection
	OperationVersion int64
	IdempotencyKey   string
	Failure          *ProcessTerminalObservation
	// StartProblem explains a failure whose process never started, or is empty.
	StartProblem StartProblem
}

// DeployWork describes a current accepted deployment that can be dispatched.
// StartVersion is the original pending operation version used by StartDeploy, and
// OperationVersion the current one.
// SlotID and GenerationID are set together once execution intent is admitted, and
// NodeID once the admitted generation is assigned to a node.
type DeployWork struct {
	Project          Project
	ClusterID        string
	Selection        RevisionSelection
	StartVersion     int64
	OperationVersion int64
	SlotID           string
	GenerationID     string
	NodeID           string
}
