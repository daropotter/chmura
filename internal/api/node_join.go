package api

// JoinNodeRequest carries a signed PKCS#10 request in DER form. JSON encodes
// the bytes as base64.
type JoinNodeRequest struct {
	CSR []byte `json:"csr"`
}

// NodeJoined is the durable metadata receipt for a node enrollment.
type NodeJoined struct {
	ID            string `json:"node-id"`
	ClusterID     string `json:"cluster-id"`
	Location      string `json:"location"`
	DeclarationID string `json:"declaration-id"`
}
