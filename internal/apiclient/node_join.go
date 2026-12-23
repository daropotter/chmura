package apiclient

import (
	"context"
	"errors"
	"strings"

	"github.com/daropotter/chmura/internal/api"
)

// JoinNode redeems a node join token with a signed DER PKCS#10 request.
// Retry with the same token, node key and idempotency key to recover the receipt.
func (c *Client) JoinNode(ctx context.Context, token, key string, csr []byte) (api.NodeJoined, error) {
	return c.joinNode(ctx, token, key, api.JoinNodeRequest{CSR: csr})
}

// JoinNodeWithCertificate requires a client certificate in the enrollment receipt.
func (c *Client) JoinNodeWithCertificate(ctx context.Context, token, key string, csr []byte) (api.NodeJoined, error) {
	return c.joinNode(ctx, token, key, api.JoinNodeRequest{CSR: csr, RequireCertificate: true})
}

func (c *Client) joinNode(ctx context.Context, token, key string, request api.JoinNodeRequest) (api.NodeJoined, error) {
	var joined api.NodeJoined
	if err := c.register(ctx, "node join", token, key, request, &joined, "nodes", "join"); err != nil {
		return api.NodeJoined{}, err
	}
	if !api.ValidAddressName(joined.ID) || !api.ValidAddressName(joined.ClusterID) ||
		!api.ValidAddressName(joined.DeclarationID) || strings.TrimSpace(joined.Location) == "" {
		return api.NodeJoined{}, errors.New("node join receipt is missing a valid identity or assignment")
	}
	if request.RequireCertificate && len(joined.CertificateDER) == 0 {
		return api.NodeJoined{}, errors.New("node join receipt is missing its client certificate")
	}
	return joined, nil
}
