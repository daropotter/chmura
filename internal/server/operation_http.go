package server

import (
	"context"
	"errors"
	"net/http"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/state"
)

type adminOperationStore interface {
	adminAuthenticator
	GetPublicOperationProgress(context.Context, string) (state.OperationProgress, error)
}

// RegisterOperationRoute adds the installation administrator's operation lookup.
func RegisterOperationRoute(mux *http.ServeMux, store adminOperationStore) {
	mux.HandleFunc("GET /v1/operations/{operation}", func(w http.ResponseWriter, r *http.Request) {
		if progress, ok := readAuthorizedOperation(w, r, store); ok {
			writeAPIJSON(w, http.StatusOK, operationSnapshot(progress))
		}
	})
}

func readAuthorizedOperation(w http.ResponseWriter, r *http.Request, store adminOperationStore) (state.OperationProgress, bool) {
	w.Header().Set("Cache-Control", "no-store")
	if !authorizeAdmin(w, r, store, "operation lookup") {
		return state.OperationProgress{}, false
	}
	progress, err := store.GetPublicOperationProgress(r.Context(), r.PathValue("operation"))
	switch {
	case errors.Is(err, state.ErrNotFound):
		writeAPIError(w, http.StatusNotFound, "operation not found")
	case err != nil:
		writeAPIError(w, http.StatusInternalServerError, "could not read operation status")
	default:
		return progress, true
	}
	return state.OperationProgress{}, false
}

func operationSnapshot(progress state.OperationProgress) api.OperationSnapshot {
	return api.OperationSnapshot{
		OperationID: progress.ID, Kind: progress.Kind, Status: string(progress.Status), Version: progress.Version,
		FailureCause: progress.FailureCause,
	}
}
