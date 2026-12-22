package apiclient

import (
	"context"
	"errors"
	"unicode/utf8"

	"github.com/daropotter/chmura/internal/api"
)

// IssueNodeJoinToken registers the caller's verifier for an existing cluster.
// An exact retry uses the same verifier, location, expiry, and request key.
func (c *Client) IssueNodeJoinToken(ctx context.Context, clusterID, token, key string, request api.IssueNodeJoinTokenRequest) (api.NodeJoinTokenIssued, error) {
	if !api.ValidAddressName(clusterID) {
		return api.NodeJoinTokenIssued{}, errors.New("a valid cluster ID is required")
	}
	if !utf8.ValidString(request.Location) {
		return api.NodeJoinTokenIssued{}, errors.New("the location must be valid UTF-8")
	}
	var issued api.NodeJoinTokenIssued
	if err := c.register(ctx, "node join token issuance", token, key, request, &issued, "clusters", clusterID, "node-join-tokens"); err != nil {
		return api.NodeJoinTokenIssued{}, err
	}
	if !api.ValidAddressName(issued.ID) || !api.ValidAddressName(issued.DeclarationID) || issued.ClusterID != clusterID ||
		issued.Location != request.Location || !issued.ExpiresAt.Equal(request.ExpiresAt) {
		return api.NodeJoinTokenIssued{}, errors.New("node join token receipt does not match the requested cluster, location and expiry")
	}
	return issued, nil
}
