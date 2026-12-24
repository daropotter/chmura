package apiclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/daropotter/chmura/internal/api"
)

// ErrDeployRequestTooLarge means the encoded body exceeds the API's size limit.
var ErrDeployRequestTooLarge = errors.New("deploy request exceeds size limit after JSON encoding")

// DeployTarget identifies an existing space and project by stable IDs.
type DeployTarget struct {
	SpaceID   string
	ProjectID string
}

// DeployBase reads the current desired revision to use for a new deploy.
func (c *Client) DeployBase(ctx context.Context, target DeployTarget, token string) (api.DeployBase, error) {
	request, err := c.newProjectRequest(ctx, http.MethodGet, target, token, nil, "deploy-base")
	if err != nil {
		return api.DeployBase{}, err
	}
	// Require both fields even for an existing project with no selection.
	var response struct {
		Version    *int64  `json:"base-version"`
		RevisionID *string `json:"base-revision-id"`
	}
	if err := c.doJSON(request, "deploy base lookup", http.StatusOK, &response); err != nil {
		return api.DeployBase{}, err
	}
	if response.Version == nil || response.RevisionID == nil || *response.Version < 0 ||
		(*response.Version == 0 && *response.RevisionID != "") ||
		(*response.Version > 0 && strings.TrimSpace(*response.RevisionID) == "") {
		return api.DeployBase{}, errors.New("invalid deploy base version or revision ID")
	}
	return api.DeployBase{Version: *response.Version, RevisionID: *response.RevisionID}, nil
}

// SubmitDeploy sends the caller's base, manifest and idempotency key and returns
// the accepted operation. For an exact retry, pass the same request and key.
func (c *Client) SubmitDeploy(ctx context.Context, target DeployTarget, token, idempotencyKey string, submission api.DeployRequest) (api.DeployAccepted, error) {
	if strings.TrimSpace(idempotencyKey) == "" {
		return api.DeployAccepted{}, errors.New("an idempotency key is required")
	}
	body, err := json.Marshal(submission)
	if err != nil {
		return api.DeployAccepted{}, fmt.Errorf("encode deploy submission: %w", err)
	}
	if len(body) > api.MaxDeployRequestBytes {
		return api.DeployAccepted{}, ErrDeployRequestTooLarge
	}
	request, err := c.newProjectRequest(ctx, http.MethodPost, target, token, bytes.NewReader(body), "deployments")
	if err != nil {
		return api.DeployAccepted{}, err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", idempotencyKey)
	var receipt api.DeployAccepted
	if err := c.doJSON(request, "deploy submission", http.StatusAccepted, &receipt); err != nil {
		return api.DeployAccepted{}, err
	}
	if strings.TrimSpace(receipt.OperationID) == "" || strings.TrimSpace(receipt.Status) == "" {
		return api.DeployAccepted{}, errors.New("deploy receipt is missing its operation ID or status")
	}
	return receipt, nil
}

func (c *Client) newProjectRequest(ctx context.Context, method string, target DeployTarget, token string, body io.Reader, resource ...string) (*http.Request, error) {
	for _, id := range []string{target.SpaceID, target.ProjectID} {
		if strings.TrimSpace(id) == "" || id == "." || id == ".." || strings.ContainsAny(id, `/\`) {
			return nil, errors.New("valid space and project IDs are required")
		}
	}
	return c.newAuthenticatedRequest(ctx, method, token, body, append([]string{"spaces", target.SpaceID, "projects", target.ProjectID}, resource...)...)
}
