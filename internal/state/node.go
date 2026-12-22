package state

// Node records an enrolled identity and its initial cluster assignment.
// DeclarationID is the cluster revision that declared the location at enrollment.
type Node struct {
	ID              string
	ClusterID       string
	Location        string
	DeclarationID   string
	PublicKeyDigest [32]byte
}

// NodeEnrollment is a node and its original client certificate.
type NodeEnrollment struct {
	Node           Node
	CertificateDER []byte
}

// RedeemNodeJoinTokenRequest binds an enrollment verifier to a node key. The
// caller proves possession of the key and supplies the SHA-256 digest of its
// DER SubjectPublicKeyInfo. The token determines the cluster and location.
type RedeemNodeJoinTokenRequest struct {
	TokenDigest     [32]byte
	PublicKeyDigest [32]byte
	IdempotencyKey  string
}
