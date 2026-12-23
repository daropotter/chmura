package api

// JoinNodeRequest carries a signed PKCS#10 request in DER form. JSON encodes
// the bytes as base64.
type JoinNodeRequest struct {
	CSR                []byte `json:"csr"`
	RequireCertificate bool   `json:"require-certificate,omitempty"`
}

// NodeJoined is the durable enrollment receipt, including the DER client
// certificate when the installation has configured a node CA.
type NodeJoined struct {
	ID             string `json:"node-id"`
	ClusterID      string `json:"cluster-id"`
	Location       string `json:"location"`
	DeclarationID  string `json:"declaration-id"`
	CertificateDER []byte `json:"client-certificate,omitempty"`
}
