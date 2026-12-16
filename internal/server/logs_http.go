package server

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/engine/k3s"
	"github.com/daropotter/chmura/internal/state"
)

type adminProjectLogsStore interface {
	adminAuthenticator
	GetProjectLogProcess(context.Context, string, string) (state.Process, error)
}

// RegisterProjectLogsRoute exposes bounded log snapshots for the project
// configured to use the supplied runtime.
func RegisterProjectLogsRoute(mux *http.ServeMux, store adminProjectLogsStore, project state.Project, resolver k3s.Resolver) {
	mux.HandleFunc("GET /v1/spaces/{space}/projects/{project}/logs", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if !authorizeAdmin(w, r, store, "project logs") {
			return
		}
		if r.PathValue("space") != project.SpaceID || r.PathValue("project") != project.ID {
			writeAPIError(w, http.StatusNotFound, "logs are unavailable for this project")
			return
		}
		tail := int64(api.DefaultLogTail)
		if values := r.URL.Query()["tail"]; len(values) > 0 {
			var err error
			tail, err = strconv.ParseInt(values[0], 10, 64)
			if err != nil || tail <= 0 || len(values) != 1 {
				writeAPIError(w, http.StatusBadRequest, "tail must be a positive line count")
				return
			}
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		process, err := store.GetProjectLogProcess(ctx, project.SpaceID, project.ID)
		if errors.Is(err, state.ErrNotFound) {
			writeAPIError(w, http.StatusNotFound, "current deploy has no recorded process")
			return
		}
		if err != nil {
			writeAPIError(w, http.StatusInternalServerError, "could not read project process")
			return
		}
		data, err := resolver.ReadProcessLogs(ctx, process, tail, api.MaxLogSnapshotBytes)
		if err != nil {
			writeLogReadError(w, ctx, err)
			return
		}
		current, err := store.GetProjectLogProcess(ctx, project.SpaceID, project.ID)
		sameProcess := current.Scope == process.Scope && current.SlotID == process.SlotID && current.GenerationID == process.GenerationID &&
			bytes.Equal(current.Identity, process.Identity) && current.StartedAt.Equal(process.StartedAt)
		switch {
		case errors.Is(err, state.ErrNotFound) || (err == nil && !sameProcess):
			writeAPIError(w, http.StatusConflict, "project process changed during log lookup")
		case err != nil:
			writeAPIError(w, http.StatusInternalServerError, "could not confirm project process")
		default:
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.Header().Set("X-Content-Type-Options", "nosniff")
			_, _ = w.Write(data)
		}
	})
}

func writeLogReadError(w http.ResponseWriter, ctx context.Context, err error) {
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		writeAPIError(w, http.StatusGatewayTimeout, "application log lookup timed out")
	case errors.Is(err, k3s.ErrStaleInstance), errors.Is(err, k3s.ErrInstanceUnavailable):
		writeAPIError(w, http.StatusConflict, "recorded process logs are unavailable")
	case errors.Is(err, k3s.ErrLogSnapshotTooLarge):
		writeAPIError(w, http.StatusRequestEntityTooLarge, "log snapshot is too large; request fewer lines")
	default:
		writeAPIError(w, http.StatusBadGateway, "could not read application logs")
	}
}
