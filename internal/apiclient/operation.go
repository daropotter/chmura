package apiclient

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/daropotter/chmura/internal/api"
)

// Operation reads the recorded snapshot of an operation by ID.
func (c *Client) Operation(ctx context.Context, id, token string) (api.OperationSnapshot, error) {
	if !api.ValidOperationID(id) {
		return api.OperationSnapshot{}, errors.New("invalid operation ID")
	}
	request, err := c.newAuthenticatedRequest(ctx, http.MethodGet, token, nil, "operations", id)
	if err != nil {
		return api.OperationSnapshot{}, err
	}
	var snapshot api.OperationSnapshot
	if err := c.doJSON(request, "operation lookup", http.StatusOK, &snapshot); err != nil {
		return api.OperationSnapshot{}, err
	}
	if !validOperationSnapshot(snapshot, id) {
		return api.OperationSnapshot{}, errors.New("invalid operation snapshot")
	}
	return snapshot, nil
}

func validOperationSnapshot(snapshot api.OperationSnapshot, id string) bool {
	return snapshot.OperationID == id && strings.TrimSpace(snapshot.Kind) != "" && strings.TrimSpace(snapshot.Status) != "" && snapshot.Version > 0
}
