package apiclient

import (
	"context"
	"errors"

	"github.com/daropotter/chmura/internal/api"
)

// CreateCluster registers an empty cluster. Pass the same name and key to retry
// the request and recover the original cluster identity.
func (c *Client) CreateCluster(ctx context.Context, name, token, idempotencyKey string) (api.Cluster, error) {
	if !api.ValidAddressName(name) {
		return api.Cluster{}, errors.New("a valid cluster name is required")
	}
	var cluster api.Cluster
	if err := c.register(ctx, "cluster creation", token, idempotencyKey, api.CreateClusterRequest{Name: name}, &cluster, "clusters"); err != nil {
		return api.Cluster{}, err
	}
	if !api.ValidAddressName(cluster.ID) || cluster.Name != name {
		return api.Cluster{}, errors.New("cluster receipt is missing a valid ID or the requested name")
	}
	return cluster, nil
}
