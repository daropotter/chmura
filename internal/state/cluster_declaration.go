package state

// ClusterDeclaration is an immutable revision of a cluster's desired configuration.
// Version orders accepted revisions within the cluster.
type ClusterDeclaration struct {
	ID             string
	ClusterID      string
	Version        int64
	BaseRevisionID string
	Manifest       []byte
}

// WriteClusterDeclarationRequest replaces a cluster's desired declaration at
// the expected base. The first write uses version zero and an empty revision ID.
// The caller authorizes the cluster and validates the manifest before writing.
type WriteClusterDeclarationRequest struct {
	ClusterID          string
	IdempotencyKey     string
	ExpectedVersion    int64
	ExpectedRevisionID string
	Manifest           []byte
}

// ClusterApplyAcceptance links an accepted declaration to its completed operation.
type ClusterApplyAcceptance struct {
	Operation   Operation
	Declaration ClusterDeclaration
}
