package state

import (
	"errors"
	"time"
)

// ErrNodeJoinTokenExpired identifies a token whose expiry is at or before the current time.
var ErrNodeJoinTokenExpired = errors.New("node join token has expired")

// NodeJoinToken is the issuance receipt for a node enrollment credential.
// DeclarationID records the cluster revision that declared the location.
type NodeJoinToken struct {
	ID            string
	ClusterID     string
	Location      string
	DeclarationID string
	ExpiresAt     time.Time
}

// IssueNodeJoinTokenRequest binds an authorized cluster and location to a
// verifier supplied by the credential issuer. The issuer retains the token.
type IssueNodeJoinTokenRequest struct {
	ClusterID      string
	Location       string
	IdempotencyKey string
	TokenDigest    [32]byte
	ExpiresAt      time.Time
}
