package server

import (
	"context"
	"errors"
	"net/http"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/state"
)

type adminProjectStore interface {
	adminAuthenticator
	CreateProject(context.Context, state.CreateProjectRequest) (state.Project, bool, error)
}

// RegisterProjectRoutes allows the installation administrator to create projects in existing spaces.
func RegisterProjectRoutes(mux *http.ServeMux, store adminProjectStore) {
	mux.HandleFunc("POST /v1/spaces/{space}/projects", func(w http.ResponseWriter, r *http.Request) {
		if !authorizeAdmin(w, r, store, "project creation") {
			return
		}
		var request api.CreateProjectRequest
		key, ok := readRegistrationRequest(w, r, "project", &request)
		if !ok {
			return
		}
		spaceID := r.PathValue("space")
		if !api.ValidAddressName(spaceID) || !api.ValidAddressName(request.Name) {
			writeAPIError(w, http.StatusBadRequest, "project creation requires a valid space ID and project name")
			return
		}
		project, _, err := store.CreateProject(r.Context(), state.CreateProjectRequest{Name: request.Name, SpaceID: spaceID, IdempotencyKey: key})
		switch {
		case errors.Is(err, state.ErrNotFound):
			writeAPIError(w, http.StatusNotFound, "space not found")
		case errors.Is(err, state.ErrConflict):
			writeAPIError(w, http.StatusConflict, "project name or request key conflicts with an existing project in the space")
		case err != nil:
			writeAPIError(w, http.StatusInternalServerError, "could not register project")
		default:
			writeAPIJSON(w, http.StatusCreated, api.Project{ID: project.ID, Name: project.Name, SpaceID: project.SpaceID})
		}
	})
}
