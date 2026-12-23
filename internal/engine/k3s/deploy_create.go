package k3s

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/daropotter/chmura/internal/state"
	"github.com/goccy/go-yaml"
)

type deployGenerationIntent struct {
	Version  int                    `yaml:"version"`
	Engine   string                 `yaml:"engine"`
	Creation instanceCreationIntent `yaml:"creation"`
}

// EncodeDeployGenerationIntent validates the resolved image and explicit
// placement, then freezes them for generation admission. The creation key
// derives from the operation ID, so a replay uses the same runtime identity.
func EncodeDeployGenerationIntent(operationID string, request InstanceRequest) ([]byte, error) {
	if strings.TrimSpace(operationID) == "" || !utf8.ValidString(operationID) {
		return nil, errors.New("deploy instance requires an explicit UTF-8 operation ID")
	}
	request.IdempotencyKey = "deploy-instance:" + operationID
	intent := deployGenerationIntent{Version: 1, Engine: "k3s", Creation: creationIntent(request)}
	if _, err := PrepareInstance(intent.Creation.request()); err != nil {
		return nil, err
	}
	return yaml.MarshalWithOptions(intent, yaml.JSON())
}

type deployGenerationReader interface {
	GetCurrentDeployGeneration(context.Context, state.DeployGenerationSelection) (state.Generation, error)
}

// EnsureAdmittedDeploy creates or reuses the instance for a current admitted
// generation. The caller authorizes the target and serializes conflicting
// runtime actions and admissions. Creation acknowledges an instance identity.
func (c Creator) EnsureAdmittedDeploy(ctx context.Context, store deployGenerationReader, selection state.DeployGenerationSelection) (CreateResult, error) {
	request, err := LoadDeployInstanceRequest(ctx, store, selection)
	if err != nil {
		return CreateResult{}, err
	}
	return c.Ensure(ctx, request)
}

// LoadDeployInstanceRequest recovers the validated plan and placement from the
// current admitted generation for an authorized rollout.
func LoadDeployInstanceRequest(ctx context.Context, store deployGenerationReader, selection state.DeployGenerationSelection) (InstanceRequest, error) {
	if err := ctx.Err(); err != nil {
		return InstanceRequest{}, err
	}
	if store == nil {
		return InstanceRequest{}, errors.New("deploy instance requires a generation store")
	}
	generation, err := store.GetCurrentDeployGeneration(ctx, selection)
	if err != nil {
		return InstanceRequest{}, err
	}
	if generation.Scope != selection.ProjectID || generation.SlotID != selection.SlotID || generation.ID != selection.GenerationID ||
		generation.OperationID != selection.OperationID || generation.Version < 1 {
		return InstanceRequest{}, state.ErrConflict
	}
	return decodeDeployGeneration(generation)
}

// EncodeRestartIntent freezes the same instance as an admitted generation for
// a restart. The new operation ID gives it its own runtime identity.
func EncodeRestartIntent(generation state.Generation, operationID string) ([]byte, error) {
	request, err := decodeDeployGeneration(generation)
	if err != nil {
		return nil, err
	}
	return EncodeDeployGenerationIntent(operationID, request)
}

func decodeDeployGeneration(generation state.Generation) (InstanceRequest, error) {
	var intent deployGenerationIntent
	if err := yaml.UnmarshalWithOptions(generation.Intent, &intent, yaml.DisallowUnknownField()); err != nil || intent.Version != 1 || intent.Engine != "k3s" {
		return InstanceRequest{}, fmt.Errorf("invalid deploy generation intent: %w", state.ErrConflict)
	}
	request := intent.Creation.request()
	canonical, err := EncodeDeployGenerationIntent(generation.OperationID, request)
	if err != nil || !bytes.Equal(canonical, generation.Intent) {
		return InstanceRequest{}, fmt.Errorf("deploy generation intent does not match the creation request: %w", state.ErrConflict)
	}
	return request, nil
}
