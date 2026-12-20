package server

import (
	"context"
	"errors"
	"net/http"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/state"
)

type adminClusterStore interface {
	adminAuthenticator
	CreateCluster(context.Context, state.CreateClusterRequest) (state.Cluster, bool, error)
}

// RegisterClusterRoutes allows the installation administrator to register an empty cluster.
func RegisterClusterRoutes(mux *http.ServeMux, store adminClusterStore) {
	mux.HandleFunc("POST /v1/clusters", func(w http.ResponseWriter, r *http.Request) {
		if !authorizeAdmin(w, r, store, "cluster creation") {
			return
		}
		var request api.CreateClusterRequest
		key, ok := readRegistrationRequest(w, r, "cluster", &request)
		if !ok {
			return
		}
		if !api.ValidAddressName(request.Name) {
			writeAPIError(w, http.StatusBadRequest, "cluster creation requires a single name without whitespace or address separators")
			return
		}
		cluster, _, err := store.CreateCluster(r.Context(), state.CreateClusterRequest{Name: request.Name, IdempotencyKey: key})
		switch {
		case errors.Is(err, state.ErrConflict):
			writeAPIError(w, http.StatusConflict, "cluster name or request key conflicts with an existing cluster")
		case err != nil:
			writeAPIError(w, http.StatusInternalServerError, "could not register cluster")
		default:
			writeAPIJSON(w, http.StatusCreated, api.Cluster{ID: cluster.ID, Name: cluster.Name})
		}
	})
}
