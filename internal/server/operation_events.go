package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/daropotter/chmura/internal/api"
	"github.com/daropotter/chmura/internal/state"
)

const (
	operationPollInterval = 500 * time.Millisecond
	operationKeepAlive    = 15 * time.Second
	operationWriteTimeout = 2 * time.Second
)

// RegisterOperationEventsRoute streams recorded operation progress, and from contacts
// what holds a running deploy. Canceling
// serverContext closes watches so ordinary HTTP requests can drain on shutdown.
func RegisterOperationEventsRoute(serverContext context.Context, mux *http.ServeMux, store adminOperationStore, contacts *NodeContacts) {
	mux.HandleFunc("GET /v1/operations/{operation}/events", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithCancel(r.Context())
		defer cancel()
		stop := context.AfterFunc(serverContext, cancel)
		defer stop()
		progress, ok := readAuthorizedOperation(w, r.WithContext(ctx), store)
		if !ok {
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		streamOperation(ctx, w, store, contacts, progress)
	})
}

func streamOperation(ctx context.Context, w http.ResponseWriter, store adminOperationStore, contacts *NodeContacts, progress state.OperationProgress) {
	controller := http.NewResponseController(w)
	ticker := time.NewTicker(operationPollInterval)
	defer ticker.Stop()
	var lastVersion int64
	var lastProblem state.StartProblem
	var lastWrite time.Time
	for ctx.Err() == nil {
		if progress.Version > lastVersion {
			snapshot := operationSnapshot(progress)
			data, err := json.Marshal(snapshot)
			if err != nil || writeEventFrame(w, controller, "event: operation\ndata: "+string(data)+"\n\n") != nil {
				return
			}
			if snapshot.Terminal() {
				return
			}
			lastVersion = progress.Version
			lastWrite = time.Now()
		}
		if problem := contacts.startProblem(progress.ID); problem != lastProblem {
			// Older clients skip an event type that they do not know.
			data, err := json.Marshal(api.StartProblemEvent{StartProblem: string(problem)})
			if err != nil || writeEventFrame(w, controller, "event: start-problem\ndata: "+string(data)+"\n\n") != nil {
				return
			}
			lastProblem = problem
			lastWrite = time.Now()
		} else if time.Since(lastWrite) >= operationKeepAlive {
			if writeEventFrame(w, controller, ": keep-alive\n\n") != nil {
				return
			}
			lastWrite = time.Now()
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			var err error
			progress, err = store.GetPublicOperationProgress(ctx, progress.ID)
			if err != nil {
				return
			}
		}
	}
}

func writeEventFrame(w http.ResponseWriter, controller *http.ResponseController, frame string) error {
	err := controller.SetWriteDeadline(time.Now().Add(operationWriteTimeout))
	if err == nil {
		defer controller.SetWriteDeadline(time.Time{})
	} else if !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	if _, err := io.WriteString(w, frame); err != nil {
		return err
	}
	return controller.Flush()
}
