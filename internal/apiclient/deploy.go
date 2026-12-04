package apiclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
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

// HTTPStatusError reports an unexpected response status from a deploy request.
type HTTPStatusError struct {
	StatusCode int
	operation  string
}

func (e *HTTPStatusError) Error() string {
	return fmt.Sprintf("%s: HTTP %d %s", e.operation, e.StatusCode, http.StatusText(e.StatusCode))
}

// DeployBase reads the current desired revision to use for a new deploy.
func (c *Client) DeployBase(ctx context.Context, target DeployTarget, token string) (api.DeployBase, error) {
	request, err := c.newDeployRequest(ctx, http.MethodGet, target, "deploy-base", token, nil)
	if err != nil {
		return api.DeployBase{}, err
	}
	// Require both fields even for an existing project with no selection.
	var response struct {
		Version    *int64  `json:"base-version"`
		RevisionID *string `json:"base-revision-id"`
	}
	if err := c.doDeploy(request, "deploy base lookup", http.StatusOK, &response); err != nil {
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
	request, err := c.newDeployRequest(ctx, http.MethodPost, target, "deployments", token, bytes.NewReader(body))
	if err != nil {
		return api.DeployAccepted{}, err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", idempotencyKey)
	var receipt api.DeployAccepted
	if err := c.doDeploy(request, "deploy submission", http.StatusAccepted, &receipt); err != nil {
		return api.DeployAccepted{}, err
	}
	if strings.TrimSpace(receipt.OperationID) == "" || strings.TrimSpace(receipt.Status) == "" {
		return api.DeployAccepted{}, errors.New("deploy receipt is missing its operation ID or status")
	}
	return receipt, nil
}

func (c *Client) newDeployRequest(ctx context.Context, method string, target DeployTarget, resource, token string, body io.Reader) (*http.Request, error) {
	for _, id := range []string{target.SpaceID, target.ProjectID} {
		if strings.TrimSpace(id) == "" || id == "." || id == ".." || strings.ContainsAny(id, `/\`) {
			return nil, errors.New("deploy requires valid space and project IDs")
		}
	}
	if token == "" || strings.ContainsAny(token, " \t\r\n") {
		return nil, errors.New("deploy requires a bearer token")
	}
	endpoint, err := url.JoinPath(c.apiURL, "spaces", url.PathEscape(target.SpaceID), "projects", url.PathEscape(target.ProjectID), resource)
	if err != nil {
		return nil, errors.New("invalid deploy endpoint path")
	}
	request, err := http.NewRequestWithContext(ctx, method, endpoint, body)
	if err != nil {
		return nil, errors.New("could not create deploy request")
	}
	request.Header.Set("Accept", "application/json")
	request.Header.Set("Authorization", "Bearer "+token)
	return request, nil
}

func (c *Client) doDeploy(request *http.Request, operation string, expectedStatus int, result any) error {
	response, err := c.http.Do(request)
	if err != nil {
		return requestError(operation, err)
	}
	defer response.Body.Close()
	if response.StatusCode != expectedStatus {
		return &HTTPStatusError{StatusCode: response.StatusCode, operation: operation}
	}
	return readJSONResponse(response, operation, result)
}
