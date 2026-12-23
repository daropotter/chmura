package server

import (
	"context"
	"errors"
	"net/http"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/state"
)

type adminProjectStatusStore interface {
	adminAuthenticator
	GetProjectDeployStatus(context.Context, string, string) (state.ProjectDeployStatus, error)
}

// RegisterProjectStatusRoute adds the administrator's project status lookup.
func RegisterProjectStatusRoute(mux *http.ServeMux, store adminProjectStatusStore) {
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
			writeAPIJSON(w, http.StatusOK, projectStatusSnapshot(status))
		}
	})
}

func projectStatusSnapshot(status state.ProjectDeployStatus) api.ProjectStatus {
	snapshot := api.ProjectStatus{ProjectID: status.ProjectID}
	if status.Operation.ID != "" {
		snapshot.Deployment = &api.DeploymentStatus{RevisionID: status.RevisionID, RevisionVersion: status.RevisionVersion,
			Operation: operationSnapshot(status.Operation), Restarts: status.Restarts}
		if process := status.Process; process != nil {
			snapshot.Deployment.Process = &api.DeployProcessStatus{EverReady: process.EverReady, TerminalCause: string(process.TerminalCause)}
		}
	}
	return snapshot
}
