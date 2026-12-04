package api

// MaxDeployRequestBytes is the largest JSON deploy submission the API accepts.
const MaxDeployRequestBytes = 1 << 20

// DeployBase describes the project's current desired selection. An existing
// project with no selection has version zero and an empty revision ID.
type DeployBase struct {
	Version    int64  `json:"base-version"`
	RevisionID string `json:"base-revision-id"`
}

// DeployRequest submits YAML with an explicitly supplied base version. Version
// zero and an empty base revision ID specify an existing project with no head.
type DeployRequest struct {
	BaseVersion    *int64 `json:"base-version"`
	BaseRevisionID string `json:"base-revision-id,omitempty"`
	Manifest       string `json:"manifest"`
}

// DeployAccepted is the durable operation receipt returned on acceptance or retry.
type DeployAccepted struct {
	OperationID string `json:"operation-id"`
	Status      string `json:"status"`
}
