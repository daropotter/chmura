package server

import (
	"context"
	"errors"
	"net/http"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/manifest"
	"github.com/daropotter/chmura/internal/state"
)

type adminClusterApplyStore interface {
	adminAuthenticator
	GetCluster(context.Context, string) (state.Cluster, error)
	CurrentClusterDeclaration(context.Context, string) (state.ClusterDeclaration, error)
	AcceptClusterApply(context.Context, state.WriteClusterDeclarationRequest) (state.ClusterApplyAcceptance, bool, error)
}

// RegisterClusterApplyRoutes lets the administrator select cluster declarations.
func RegisterClusterApplyRoutes(mux *http.ServeMux, store adminClusterApplyStore) {
	mux.HandleFunc("GET /v1/clusters/{cluster}/apply-base", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if !authorizeAdmin(w, r, store, "cluster apply") {
			return
		}
		ctx, clusterID := r.Context(), r.PathValue("cluster")
		declaration, err := store.CurrentClusterDeclaration(ctx, clusterID)
		if errors.Is(err, state.ErrNotFound) {
			_, err = store.GetCluster(ctx, clusterID)
		}
		switch {
		case errors.Is(err, state.ErrNotFound):
			writeAPIError(w, http.StatusNotFound, "cluster not found")
		case err != nil:
			writeAPIError(w, http.StatusInternalServerError, "could not read cluster apply base")
		default:
			writeAPIJSON(w, http.StatusOK, api.ClusterApplyBase{Version: declaration.Version, RevisionID: declaration.ID})
		}
	})
	mux.HandleFunc("POST /v1/clusters/{cluster}/declarations", func(w http.ResponseWriter, r *http.Request) {
		if !authorizeAdmin(w, r, store, "cluster apply") {
			return
		}
		key, ok := jsonMutationKey(w, r)
		if !ok {
			return
		}
		var request api.ClusterApplyRequest
		if err := decodeJSONRequest(w, r, api.MaxClusterApplyRequestBytes, &request); err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				writeAPIError(w, http.StatusRequestEntityTooLarge, "cluster apply request is too large")
			} else {
				writeAPIError(w, http.StatusBadRequest, "expected one JSON cluster apply request")
			}
			return
		}
		clusterID := r.PathValue("cluster")
		if !api.ValidAddressName(clusterID) {
			writeAPIError(w, http.StatusBadRequest, "cluster apply requires a valid cluster ID")
			return
		}
		if !validManifestBase(request.BaseVersion, request.BaseRevisionID, request.Manifest) {
			writeAPIError(w, http.StatusBadRequest, "cluster apply requires a manifest and a valid base version/revision pair")
			return
		}
		declaration := []byte(request.Manifest)
		if _, err := manifest.ParseCluster(declaration); err != nil {
			writeAPIError(w, http.StatusBadRequest, "invalid cluster manifest")
			return
		}
		accepted, _, err := store.AcceptClusterApply(r.Context(), state.WriteClusterDeclarationRequest{
			ClusterID: clusterID, IdempotencyKey: key, ExpectedVersion: *request.BaseVersion,
			ExpectedRevisionID: request.BaseRevisionID, Manifest: declaration,
		})
		switch {
		case errors.Is(err, state.ErrNotFound):
			writeAPIError(w, http.StatusNotFound, "cluster not found")
		case errors.Is(err, state.ErrConflict):
			writeAPIError(w, http.StatusConflict, "cluster apply conflicts with the current declaration or an existing request")
		case err != nil:
			writeAPIError(w, http.StatusInternalServerError, "could not accept cluster apply")
		default:
			writeAPIJSON(w, http.StatusAccepted, api.ClusterApplyAccepted{OperationID: accepted.Operation.ID,
				Status: string(accepted.Operation.Status), RevisionID: accepted.Declaration.ID, RevisionVersion: accepted.Declaration.Version})
		}
	})
}
