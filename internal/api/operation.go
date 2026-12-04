package api

// OperationSnapshot is the public read-only view of a recorded operation.
type OperationSnapshot struct {
	OperationID string `json:"operation-id"`
	Kind        string `json:"kind"`
	Status      string `json:"status"`
	Version     int64  `json:"version"`
}
