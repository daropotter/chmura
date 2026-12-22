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
	var joined api.NodeJoined
	if err := c.register(ctx, "node join", token, key, api.JoinNodeRequest{CSR: csr}, &joined, "nodes", "join"); err != nil {
		return api.NodeJoined{}, err
	}
	if !api.ValidAddressName(joined.ID) || !api.ValidAddressName(joined.ClusterID) ||
		!api.ValidAddressName(joined.DeclarationID) || strings.TrimSpace(joined.Location) == "" {
		return api.NodeJoined{}, errors.New("node join receipt is missing a valid identity or assignment")
	}
	return joined, nil
}
