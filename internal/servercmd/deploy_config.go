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
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/tools/clientcmd"
)

type deployConfig struct {
	SpaceID     string `json:"space-id"`
	ProjectID   string `json:"project-id"`
	Kubeconfig  string `json:"kubeconfig"`
	Namespace   string `json:"namespace"`
	Node        string `json:"node"`
	CPUMilli    int64  `json:"cpu-milli"`
	MemoryBytes int64  `json:"memory-bytes"`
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

func configureProjectDeploy(ctx context.Context, mux *http.ServeMux, database *sqlite.Store, path string) (server.DeployWorker, error) {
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
	rules := &clientcmd.ClientConfigLoadingRules{ExplicitPath: config.Kubeconfig}
	raw, err := rules.Load()
	if err != nil {
		return server.DeployWorker{}, fmt.Errorf("load deploy kubeconfig: %w", err)
	}
	selected := raw.Contexts[raw.CurrentContext]
	if raw.CurrentContext == "" || selected == nil || raw.Clusters[selected.Cluster] == nil || raw.Clusters[selected.Cluster].Server == "" {
		return server.DeployWorker{}, errors.New("deploy kubeconfig requires a current context with an explicit cluster server")
	}
	rest, err := clientcmd.NewNonInteractiveClientConfig(*raw, raw.CurrentContext, &clientcmd.ConfigOverrides{}, rules).ClientConfig()
	if err != nil {
		return server.DeployWorker{}, fmt.Errorf("configure deploy runtime: %w", err)
	}
	client, err := coreclient.NewForConfig(rest)
	if err != nil {
		return server.DeployWorker{}, fmt.Errorf("create deploy runtime client: %w", err)
	}
	resolver := k3s.Resolver{Client: client}
	server.RegisterProjectLogsRoute(mux, database, project, resolver)
	return server.DeployWorker{
		Store: projectDeployStore{Store: database, project: project},
		Slots: &supervision.SlotRunner{},
		Runtime: func(_ context.Context, clusterID string) (k3s.Supervisor, error) {
			if clusterID != space.ClusterID {
				return k3s.Supervisor{}, state.ErrConflict
			}
			return k3s.Supervisor{Resolver: resolver}, nil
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
