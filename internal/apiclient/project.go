package apiclient

import (
	"context"
	"errors"

	"github.com/daropotter/chmura/internal/api"
)

// CreateProject registers a project in an existing space. The same space, name
// and key recover the original project identity after an exact retry.
func (c *Client) CreateProject(ctx context.Context, spaceID, name, token, idempotencyKey string) (api.Project, error) {
	if !api.ValidAddressName(spaceID) || !api.ValidAddressName(name) {
		return api.Project{}, errors.New("a valid space ID and project name are required")
	}
	var project api.Project
	request := api.CreateProjectRequest{Name: name}
	if err := c.register(ctx, "project creation", token, idempotencyKey, request, &project, "spaces", spaceID, "projects"); err != nil {
		return api.Project{}, err
	}
	if !api.ValidAddressName(project.ID) || project.Name != name || project.SpaceID != spaceID {
		return api.Project{}, errors.New("project receipt is missing a valid ID or the requested space and name")
	}
	return project, nil
}
