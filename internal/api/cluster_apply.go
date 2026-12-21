package api

// MaxClusterApplyRequestBytes bounds the encoded cluster declaration request body.
const MaxClusterApplyRequestBytes = 1 << 20

// ClusterApplyBase is the current cluster declaration or the empty first base.
type ClusterApplyBase struct {
	Version    int64  `json:"base-version"`
	RevisionID string `json:"base-revision-id"`
}

// ClusterApplyRequest submits YAML against an explicit cluster declaration base.
type ClusterApplyRequest struct {
	BaseVersion    *int64 `json:"base-version"`
	BaseRevisionID string `json:"base-revision-id,omitempty"`
	Manifest       string `json:"manifest"`
}

// ClusterApplyAccepted identifies the recorded operation and declaration revision.
type ClusterApplyAccepted struct {
	OperationID     string `json:"operation-id"`
	Status          string `json:"status"`
	RevisionID      string `json:"revision-id"`
	RevisionVersion int64  `json:"revision-version"`
}
