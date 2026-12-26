package server

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/state"
)

type adminProjectStatusStore interface {
	adminAuthenticator
	GetProjectDeployStatus(context.Context, string, string) (state.ProjectDeployStatus, error)
}

// RegisterProjectStatusRoute adds the administrator's project status lookup. It
// takes the last contact with each node, and what holds a version that does not
// start, from contacts.
func RegisterProjectStatusRoute(mux *http.ServeMux, store adminProjectStatusStore, contacts *NodeContacts) {
	mux.HandleFunc("GET /v1/spaces/{space}/projects/{project}/status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if !authorizeAdmin(w, r, store, "project status") {
			return
		}
		status, err := store.GetProjectDeployStatus(r.Context(), r.PathValue("space"), r.PathValue("project"))
		switch {
		case errors.Is(err, state.ErrNotFound):
			writeAPIError(w, http.StatusNotFound, "project not found in space")
		case err != nil:
			writeAPIError(w, http.StatusInternalServerError, "could not read project status")
		default:
			writeAPIJSON(w, http.StatusOK, projectStatusSnapshot(status, contacts))
		}
	})
}

func projectStatusSnapshot(status state.ProjectDeployStatus, contacts *NodeContacts) api.ProjectStatus {
	snapshot := api.ProjectStatus{ProjectID: status.ProjectID}
	if status.Operation.ID != "" {
		snapshot.Deployment = &api.DeploymentStatus{RevisionID: status.RevisionID, RevisionVersion: status.RevisionVersion,
			Operation: operationSnapshot(status.Operation), Restarts: status.Restarts, Node: nodeStatusSnapshot(status.NodeID, contacts)}
		snapshot.Deployment.Process = processStatusSnapshot(status.Process)
		if !snapshot.Deployment.Operation.Terminal() || status.Operation.Status == state.OperationSucceeded {
			snapshot.Deployment.StartProblem = startProblemSnapshot(status.Process, status.RunID, contacts)
		}
	}
	for _, earlier := range status.Earlier {
		snapshot.EarlierVersions = append(snapshot.EarlierVersions, api.EarlierVersionStatus{Slot: earlier.SlotID, RevisionID: earlier.RevisionID,
			RevisionVersion: earlier.RevisionVersion, Process: processStatusSnapshot(earlier.Process), Restarts: earlier.Restarts,
			StartProblem: startProblemSnapshot(earlier.Process, earlier.RunID, contacts), Node: nodeStatusSnapshot(earlier.NodeID, contacts)})
	}
	return snapshot
}

// startProblemSnapshot is empty once a process is known, because it has started.
func startProblemSnapshot(process *state.DeployProcessStatus, runID string, contacts *NodeContacts) string {
	if process != nil {
		return ""
	}
	return string(contacts.startProblem(runID))
}

func nodeStatusSnapshot(id string, contacts *NodeContacts) *api.NodeStatus {
	if id == "" {
		return nil
	}
	node := &api.NodeStatus{NodeID: id}
	if since, ok := contacts.since(id); ok {
		seconds := int64(since / time.Second)
		node.LastContactSeconds = &seconds
	}
	return node
}

func processStatusSnapshot(process *state.DeployProcessStatus) *api.DeployProcessStatus {
	if process == nil {
		return nil
	}
	return &api.DeployProcessStatus{EverReady: process.EverReady, TerminalCause: string(process.TerminalCause)}
}
