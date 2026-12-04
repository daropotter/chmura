package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"mime"
	"net/http"
	"strings"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/state"
)

// AdminDeployStore verifies the built-in administrator and serves deploys.
type AdminDeployStore interface {
	DeployStore
	adminAuthenticator
	CurrentRevision(context.Context, string, string) (state.RevisionSelection, error)
}

// RegisterDeployRoutes adds the stateful deploy endpoints. The bootstrapped
// administrator has installation-wide access to existing project targets.
func RegisterDeployRoutes(mux *http.ServeMux, store AdminDeployStore) {
	mux.HandleFunc("GET /v1/spaces/{space}/projects/{project}/deploy-base", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if !authorizeAdmin(w, r, store, "deploy") {
			return
		}
		ctx, spaceID, projectID := r.Context(), r.PathValue("space"), r.PathValue("project")
		selection, err := store.CurrentRevision(ctx, spaceID, projectID)
		if errors.Is(err, state.ErrNotFound) {
			// Check whether the project exists and simply has no selection yet.
			_, err = store.GetProject(ctx, spaceID, projectID)
		}
		switch {
		case errors.Is(err, state.ErrNotFound):
			writeAPIError(w, http.StatusNotFound, "project not found in space")
		case err != nil:
			writeAPIError(w, http.StatusInternalServerError, "could not read deploy base")
		default:
			writeAPIJSON(w, http.StatusOK, api.DeployBase{Version: selection.Version, RevisionID: selection.RevisionID})
		}
	})
	mux.HandleFunc("POST /v1/spaces/{space}/projects/{project}/deployments", func(w http.ResponseWriter, r *http.Request) {
		if !authorizeAdmin(w, r, store, "deploy") {
			return
		}
		keys := r.Header.Values("Idempotency-Key")
		if len(keys) != 1 || strings.TrimSpace(keys[0]) == "" {
			writeAPIError(w, http.StatusBadRequest, "one Idempotency-Key header is required")
			return
		}
		mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil || mediaType != "application/json" {
			writeAPIError(w, http.StatusUnsupportedMediaType, "Content-Type must be application/json")
			return
		}
		request, err := decodeDeployRequest(w, r)
		if err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				writeAPIError(w, http.StatusRequestEntityTooLarge, "deploy request is too large")
			} else {
				writeAPIError(w, http.StatusBadRequest, "expected one JSON deploy request")
			}
			return
		}
		if !validDeployRequest(request) {
			writeAPIError(w, http.StatusBadRequest, "deploy requires a manifest and a valid base version/revision pair")
			return
		}
		accepted, _, err := SubmitDeploy(r.Context(), store, DeploySubmission{
			SpaceID: r.PathValue("space"), ProjectID: r.PathValue("project"), IdempotencyKey: keys[0],
			ExpectedVersion: *request.BaseVersion, ExpectedRevisionID: request.BaseRevisionID, Manifest: []byte(request.Manifest),
		})
		switch {
		case errors.Is(err, ErrInvalidDeployManifest):
			writeAPIError(w, http.StatusBadRequest, "invalid deploy manifest")
		case errors.Is(err, state.ErrNotFound):
			writeAPIError(w, http.StatusNotFound, "project not found in space")
		case errors.Is(err, state.ErrConflict):
			writeAPIError(w, http.StatusConflict, "deploy conflicts with project state or an existing request")
		case err != nil:
			writeAPIError(w, http.StatusInternalServerError, "could not accept deploy")
		default:
			writeAPIJSON(w, http.StatusAccepted, api.DeployAccepted{OperationID: accepted.Operation.ID, Status: string(accepted.Operation.Status)})
		}
	})
}

func decodeDeployRequest(w http.ResponseWriter, r *http.Request) (api.DeployRequest, error) {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, api.MaxDeployRequestBytes))
	decoder.DisallowUnknownFields()
	var request api.DeployRequest
	if err := decoder.Decode(&request); err != nil {
		return api.DeployRequest{}, err
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			err = errors.New("additional JSON value")
		}
		return api.DeployRequest{}, err
	}
	return request, nil
}

func validDeployRequest(request api.DeployRequest) bool {
	if request.BaseVersion == nil || strings.TrimSpace(request.Manifest) == "" {
		return false
	}
	if *request.BaseVersion == 0 {
		return request.BaseRevisionID == ""
	}
	return *request.BaseVersion > 0 && *request.BaseVersion < math.MaxInt64 && strings.TrimSpace(request.BaseRevisionID) != ""
}
