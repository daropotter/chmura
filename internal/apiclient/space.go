package apiclient

import (
	"context"
	"errors"

	"github.com/daropotter/chmura/internal/api"
)

// CreateSpace registers an empty space in an existing cluster. Pass the same
// request and key to recover the original space identity after an exact retry.
func (c *Client) CreateSpace(ctx context.Context, token, idempotencyKey string, request api.CreateSpaceRequest) (api.Space, error) {
	if !api.ValidAddressName(request.Name) || !api.ValidAddressName(request.ClusterName) {
		return api.Space{}, errors.New("valid space and cluster names are required")
	}
	var space api.Space
	if err := c.register(ctx, "space creation", token, idempotencyKey, request, &space, "spaces"); err != nil {
		return api.Space{}, err
	}
	if !api.ValidAddressName(space.ID) || !api.ValidAddressName(space.ClusterID) || space.Name != request.Name {
		return api.Space{}, errors.New("space receipt is missing a valid space ID, cluster ID or the requested name")
	}
	return space, nil
}
