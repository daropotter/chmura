package apiclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/daropotter/chmura/internal/api"
)

// ErrClusterRequestTooLarge means the encoded body exceeds the API's size limit.
var ErrClusterRequestTooLarge = errors.New("cluster request exceeds size limit after JSON encoding")

// CreateCluster registers an empty cluster. Pass the same name and key to retry
// the request and recover the original cluster identity.
func (c *Client) CreateCluster(ctx context.Context, name, token, idempotencyKey string) (api.Cluster, error) {
	if !api.ValidClusterName(name) {
		return api.Cluster{}, errors.New("a valid cluster name is required")
	}
	if strings.TrimSpace(idempotencyKey) == "" {
		return api.Cluster{}, errors.New("an idempotency key is required")
	}
	body, err := json.Marshal(api.CreateClusterRequest{Name: name})
	if err != nil {
		return api.Cluster{}, fmt.Errorf("encode cluster request: %w", err)
	}
	if len(body) > api.MaxClusterRequestBytes {
		return api.Cluster{}, ErrClusterRequestTooLarge
	}
	request, err := c.newAuthenticatedRequest(ctx, http.MethodPost, token, bytes.NewReader(body), "clusters")
	if err != nil {
		return api.Cluster{}, err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", idempotencyKey)
	var cluster api.Cluster
	if err := c.doJSON(request, "cluster creation", http.StatusCreated, &cluster); err != nil {
		return api.Cluster{}, err
	}
	if !api.ValidClusterName(cluster.ID) || cluster.Name != name {
		return api.Cluster{}, errors.New("cluster receipt is missing a valid ID or the requested name")
	}
	return cluster, nil
}
