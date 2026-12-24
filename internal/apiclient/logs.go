package apiclient

import (
	"context"
	"errors"
	"io"
	"mime"
	"net/http"
	"strconv"

	"github.com/daropotter/chmura/internal/api"
)

// ProjectLogs reads the last tail lines of the current deployment's process, or
// with a revision ID, of that version if it is still in place.
func (c *Client) ProjectLogs(ctx context.Context, target DeployTarget, token, revisionID string, tail int64) ([]byte, error) {
	if tail <= 0 {
		return nil, errors.New("tail must be a positive line count")
	}
	resource := []string{"logs"}
	if revisionID != "" {
		if !api.ValidOperationID(revisionID) {
			return nil, errors.New("a valid revision ID is required")
		}
		resource = []string{"revisions", revisionID, "logs"}
	}
	request, err := c.newProjectRequest(ctx, http.MethodGet, target, token, nil, resource...)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Accept", "text/plain")
	query := request.URL.Query()
	query.Set("tail", strconv.FormatInt(tail, 10))
	request.URL.RawQuery = query.Encode()
	response, err := c.http.Do(request)
	if err != nil {
		return nil, requestError("project logs", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, &HTTPStatusError{StatusCode: response.StatusCode, operation: "project logs"}
	}
	kind, _, err := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if err != nil || kind != "text/plain" {
		return nil, errors.New("project logs must return plain text")
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, api.MaxLogSnapshotBytes+1))
	if err != nil {
		return nil, requestError("read project logs", err)
	}
	if len(data) > api.MaxLogSnapshotBytes {
		return nil, errors.New("project logs response is too large")
	}
	return data, nil
}
