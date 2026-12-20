package api

// MaxRegistrationRequestBytes bounds the JSON body for cluster and space creation.
const MaxRegistrationRequestBytes = 4 << 10

// CreateClusterRequest registers an explicitly named, empty cluster.
type CreateClusterRequest struct {
	Name string `json:"name"`
}

// Cluster identifies a registered cluster in an installation.
type Cluster struct {
	ID   string `json:"cluster-id"`
	Name string `json:"name"`
}
