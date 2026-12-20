package api

// CreateSpaceRequest registers an empty space in an existing named cluster.
type CreateSpaceRequest struct {
	Name        string `json:"name"`
	ClusterName string `json:"cluster-name"`
}

// Space identifies a registered space and its cluster binding.
type Space struct {
	ID        string `json:"space-id"`
	Name      string `json:"name"`
	ClusterID string `json:"cluster-id"`
}
