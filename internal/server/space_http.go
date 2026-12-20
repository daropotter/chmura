package server

import (
	"context"
	"errors"
	"net/http"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/state"
)

type adminSpaceStore interface {
	adminAuthenticator
	GetClusterByName(context.Context, string) (state.Cluster, error)
	CreateSpace(context.Context, state.CreateSpaceRequest) (state.Space, bool, error)
}

// RegisterSpaceRoutes allows the installation administrator to create spaces.
func RegisterSpaceRoutes(mux *http.ServeMux, store adminSpaceStore) {
	mux.HandleFunc("POST /v1/spaces", func(w http.ResponseWriter, r *http.Request) {
		if !authorizeAdmin(w, r, store, "space creation") {
			return
		}
		var request api.CreateSpaceRequest
		key, ok := readRegistrationRequest(w, r, "space", &request)
		if !ok {
			return
		}
		if !api.ValidAddressName(request.Name) || !api.ValidAddressName(request.ClusterName) {
			writeAPIError(w, http.StatusBadRequest, "space creation requires valid space and cluster names")
			return
		}
		ctx := r.Context()
		cluster, err := store.GetClusterByName(ctx, request.ClusterName)
		if err != nil {
			writeSpaceCreationError(w, err)
			return
		}
		space, _, err := store.CreateSpace(ctx, state.CreateSpaceRequest{Name: request.Name, ClusterID: cluster.ID, IdempotencyKey: key})
		if err != nil {
			writeSpaceCreationError(w, err)
			return
		}
		writeAPIJSON(w, http.StatusCreated, api.Space{ID: space.ID, Name: space.Name, ClusterID: space.ClusterID})
	})
}

func writeSpaceCreationError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, state.ErrNotFound):
		writeAPIError(w, http.StatusNotFound, "cluster not found")
	case errors.Is(err, state.ErrConflict):
		writeAPIError(w, http.StatusConflict, "space name or request key conflicts with an existing space")
	default:
		writeAPIError(w, http.StatusInternalServerError, "could not register space")
	}
}
