package apiclient

import (
	"context"
	"errors"
	"net/http"

	"github.com/daropotter/chmura/internal/api"
)

// ProjectStatus reads the recorded deploy status of the selected project.
func (c *Client) ProjectStatus(ctx context.Context, target DeployTarget, token string) (api.ProjectStatus, error) {
	request, err := c.newProjectRequest(ctx, http.MethodGet, target, "status", token, nil)
	if err != nil {
		return api.ProjectStatus{}, err
	}
	var response api.ProjectStatus
	if err := c.doJSON(request, "project status", http.StatusOK, &response); err != nil {
		return api.ProjectStatus{}, err
	}
	if response.ProjectID != target.ProjectID {
		return api.ProjectStatus{}, errors.New("project status returned a different project ID")
	}
	if deploy := response.Deployment; deploy != nil {
		op := deploy.Operation
		if !api.ValidOperationID(deploy.RevisionID) || deploy.RevisionVersion <= 0 ||
			!api.ValidOperationID(op.OperationID) || op.Kind != "deploy" || !validOperationSnapshot(op, op.OperationID) {
			return api.ProjectStatus{}, errors.New("invalid project deployment status")
		}
	}
	for _, earlier := range response.EarlierVersions {
		if earlier.Slot == "" || !api.ValidOperationID(earlier.RevisionID) || earlier.RevisionVersion <= 0 {
			return api.ProjectStatus{}, errors.New("invalid earlier version status")
		}
	}
	return response, nil
}
