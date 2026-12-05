package server

import (
	"context"
	"errors"
	"fmt"

	"github.com/goccy/go-yaml"

	"github.com/daropotter/chmura/internal/deployment"
	"github.com/daropotter/chmura/internal/manifest"
	"github.com/daropotter/chmura/internal/state"
)

// ErrInvalidDeployManifest identifies a manifest that cannot be submitted.
var ErrInvalidDeployManifest = errors.New("invalid deploy manifest")

// DeploySubmission carries user-supplied YAML and the caller's authorized target.
// The expected base is read by the client before submitting this command.
type DeploySubmission struct {
	SpaceID            string
	ProjectID          string
	IdempotencyKey     string
	ExpectedVersion    int64
	ExpectedRevisionID string
	Manifest           []byte
}

// DeployStore resolves the project and atomically accepts a validated deploy.
type DeployStore interface {
	GetProject(ctx context.Context, spaceID, projectID string) (state.Project, error)
	AcceptDeploy(ctx context.Context, request state.DeployRequest) (state.DeployAcceptance, bool, error)
}

// SubmitDeploy validates the target declaration and plans its single prebuilt
// application before handing the normalized manifest to the store. The caller
// must authorize access to the space and project before calling this function.
func SubmitDeploy(ctx context.Context, store DeployStore, request DeploySubmission) (state.DeployAcceptance, bool, error) {
	if err := ctx.Err(); err != nil {
		return state.DeployAcceptance{}, false, err
	}
	project, err := parseDeployManifest(request.Manifest)
	if err != nil {
		return state.DeployAcceptance{}, false, err
	}
	target, err := store.GetProject(ctx, request.SpaceID, request.ProjectID)
	if err != nil {
		return state.DeployAcceptance{}, false, err
	}
	if _, err := planDeploy(project, target.Name); err != nil {
		return state.DeployAcceptance{}, false, err
	}
	// JSON-style quoting preserves string values that resemble YAML scalars.
	canonical, err := yaml.MarshalWithOptions(project, yaml.JSON())
	if err != nil {
		return state.DeployAcceptance{}, false, fmt.Errorf("encode deploy manifest: %w", err)
	}
	return store.AcceptDeploy(ctx, state.DeployRequest{
		SpaceID: request.SpaceID, ProjectID: request.ProjectID, IdempotencyKey: request.IdempotencyKey,
		ExpectedVersion: request.ExpectedVersion, ExpectedRevisionID: request.ExpectedRevisionID, Manifest: canonical,
	})
}

func parseDeployManifest(data []byte) (*manifest.Project, error) {
	project, err := manifest.Parse(data)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidDeployManifest, err)
	}
	return project, nil
}

func planDeploy(project *manifest.Project, projectName string) (*deployment.InstancePlan, error) {
	if project.Name != projectName {
		return nil, fmt.Errorf("manifest project %q does not match target %q: %w", project.Name, projectName, state.ErrConflict)
	}
	if len(project.Applications) != 1 {
		return nil, fmt.Errorf("%w: deploy requires exactly one application", ErrInvalidDeployManifest)
	}
	var application string
	for name := range project.Applications {
		application = name
	}
	plan, err := deployment.PlanInstance(project, application)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidDeployManifest, err)
	}
	return plan, nil
}
