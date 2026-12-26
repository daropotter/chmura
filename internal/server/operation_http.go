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

// RegisterOperationRoute adds the installation administrator's operation lookup. It
// takes what holds a running deploy from contacts.
func RegisterOperationRoute(mux *http.ServeMux, store adminOperationStore, contacts *NodeContacts) {
	mux.HandleFunc("GET /v1/operations/{operation}", func(w http.ResponseWriter, r *http.Request) {
		if progress, ok := readAuthorizedOperation(w, r, store); ok {
			snapshot := operationSnapshot(progress)
			if !snapshot.Terminal() {
				snapshot.StartProblem = string(contacts.startProblem(progress.ID))
			}
			writeAPIJSON(w, http.StatusOK, snapshot)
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
		FailureCause: progress.FailureCause, StartProblem: string(progress.StartProblem),
	}
}
