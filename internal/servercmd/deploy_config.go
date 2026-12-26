package servercmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/daropotter/chmura/internal/engine/k3s"
	"github.com/daropotter/chmura/internal/server"
	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
	"github.com/daropotter/chmura/internal/supervision"
	"github.com/distribution/reference"
	"k8s.io/apimachinery/pkg/util/validation"
)

type deployConfig struct {
	SpaceID     string `json:"space-id"`
	ProjectID   string `json:"project-id"`
	Kubeconfig  string `json:"kubeconfig"`
	Namespace   string `json:"namespace"`
	Node        string `json:"node"`
	CPUMilli    int64  `json:"cpu-milli"`
	MemoryBytes int64  `json:"memory-bytes"`
	AgentNodeID string `json:"agent-node-id"`
}

func readDeployConfig(path string) (deployConfig, error) {
	file, err := os.Open(path)
	if err != nil {
		return deployConfig{}, fmt.Errorf("open deploy config: %w", err)
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	var config deployConfig
	if err := decoder.Decode(&config); err != nil {
		return deployConfig{}, &usageError{fmt.Errorf("decode deploy config: %w", err)}
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF {
		return deployConfig{}, &usageError{errors.New("deploy config must contain one JSON object")}
	}
	if strings.TrimSpace(config.SpaceID) == "" || strings.TrimSpace(config.ProjectID) == "" || strings.TrimSpace(config.Kubeconfig) == "" ||
		len(validation.IsDNS1123Label(config.Namespace)) != 0 || len(validation.IsDNS1123Subdomain(config.Node)) != 0 ||
		config.CPUMilli <= 0 || config.MemoryBytes <= 0 {
		return deployConfig{}, &usageError{errors.New("deploy config requires space and project IDs, kubeconfig, namespace, node and positive CPU/memory allocation")}
	}
	if !filepath.IsAbs(config.Kubeconfig) {
		config.Kubeconfig = filepath.Join(filepath.Dir(path), config.Kubeconfig)
	}
	return config, nil
}

func configureProjectDeploy(ctx context.Context, mux *http.ServeMux, database *sqlite.Store, path string, agentChannel bool, contacts *server.NodeContacts) (server.DeployWorker, error) {
	config, err := readDeployConfig(path)
	if err != nil {
		return server.DeployWorker{}, err
	}
	project, err := database.GetProject(ctx, config.SpaceID, config.ProjectID)
	if err != nil {
		return server.DeployWorker{}, fmt.Errorf("read deploy project: %w", err)
	}
	space, err := database.GetSpace(ctx, project.SpaceID)
	if err != nil {
		return server.DeployWorker{}, fmt.Errorf("read deploy space: %w", err)
	}
	if config.AgentNodeID != "" {
		if !agentChannel {
			return server.DeployWorker{}, &usageError{errors.New("agent-node-id in the deploy config requires --agent-listen")}
		}
		node, err := database.GetNode(ctx, config.AgentNodeID)
		if errors.Is(err, state.ErrNotFound) || err == nil && node.ClusterID != space.ClusterID {
			return server.DeployWorker{}, &usageError{errors.New("agent-node-id must name an enrolled node of the project's cluster")}
		}
		if err != nil {
			return server.DeployWorker{}, fmt.Errorf("read agent node: %w", err)
		}
		if err := assignRenamed(ctx, database, project.ID, node.ID); err != nil {
			return server.DeployWorker{}, err
		}
	}
	client, err := k3s.ClientFromKubeconfig(config.Kubeconfig)
	if err != nil {
		return server.DeployWorker{}, fmt.Errorf("configure deploy runtime: %w", err)
	}
	resolver, late := k3s.Resolver{Client: client}, &k3s.LateChecks{}
	server.RegisterProjectLogsRoute(mux, database, project, resolver)
	return server.DeployWorker{
		Store:       projectDeployStore{Store: database, project: project},
		Slots:       &supervision.SlotRunner{},
		AgentNodeID: config.AgentNodeID,
		Contacts:    contacts,
		Runtime: func(_ context.Context, clusterID string) (k3s.Supervisor, error) {
			if clusterID != space.ClusterID {
				return k3s.Supervisor{}, state.ErrConflict
			}
			return k3s.Supervisor{Resolver: resolver, Late: late}, nil
		},
		Place: func(_ context.Context, prepared server.PreparedDeploy) (k3s.InstanceRequest, error) {
			image, err := reference.ParseNormalizedNamed(prepared.Plan.Image)
			if err != nil {
				return k3s.InstanceRequest{}, err
			}
			if _, pinned := image.(reference.Canonical); !pinned {
				return k3s.InstanceRequest{}, server.ErrDeployImageDigestRequired
			}
			return k3s.InstanceRequest{ResolvedImage: prepared.Plan.Image, Namespace: config.Namespace,
				NodeName: config.Node, CPUMilli: config.CPUMilli, MemoryBytes: config.MemoryBytes}, nil
		},
	}, nil
}

// assignRenamed gives the node the applications that an earlier release started
// without a node and then left running under their old name, so that it can stop
// them. The node then also gets the current application, because the old one must
// not stop while nothing supervises its successor. The old ones come last, so a
// start that was interrupted is repeated. Later deploys assign what they replace.
func assignRenamed(ctx context.Context, database *sqlite.Store, projectID, nodeID string) error {
	renamed, err := database.ListRenamedWithoutNode(ctx, projectID)
	if err != nil {
		return fmt.Errorf("read renamed applications: %w", err)
	}
	if len(renamed) == 0 {
		return nil
	}
	current, err := database.ListCurrentGenerations(ctx, projectID)
	if err != nil {
		return fmt.Errorf("read current applications: %w", err)
	}
	current = slices.DeleteFunc(current, func(generation state.Generation) bool {
		return slices.ContainsFunc(renamed, func(old state.Generation) bool { return old.ID == generation.ID })
	})
	for _, generation := range append(current, renamed...) {
		_, _, err := database.AssignGeneration(ctx, state.AssignGenerationRequest{NodeID: nodeID, Scope: projectID,
			SlotID: generation.SlotID, GenerationID: generation.ID})
		// A conflict means that another node already has it.
		if err != nil && !errors.Is(err, state.ErrConflict) {
			return fmt.Errorf("assign renamed application: %w", err)
		}
	}
	return nil
}

type projectDeployStore struct {
	*sqlite.Store
	project state.Project
}

func (s projectDeployStore) ListDeployWork(ctx context.Context, startKey string) ([]state.DeployWork, error) {
	items, err := s.Store.ListDeployWork(ctx, startKey)
	return slices.DeleteFunc(items, func(item state.DeployWork) bool {
		return item.Project.ID != s.project.ID || item.Project.SpaceID != s.project.SpaceID
	}), err
}
