package api

import "time"

// IssueNodeJoinTokenRequest binds a hex-encoded verifier to a declared location.
type IssueNodeJoinTokenRequest struct {
	Location    string    `json:"location"`
	TokenDigest string    `json:"token-digest"`
	ExpiresAt   time.Time `json:"expires-at"`
}

// NodeJoinTokenIssued is the metadata receipt for an issued credential.
type NodeJoinTokenIssued struct {
	ID            string    `json:"token-id"`
	ClusterID     string    `json:"cluster-id"`
	Location      string    `json:"location"`
	DeclarationID string    `json:"declaration-id"`
	ExpiresAt     time.Time `json:"expires-at"`
}
