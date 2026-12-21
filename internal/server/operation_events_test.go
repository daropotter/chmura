package server

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/daropotter/chmura/internal/state"
)

func TestOperationStreamKeepsIdleConnectionAlive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 16*time.Second)
		defer cancel()
		writer := &eventRecorder{ResponseRecorder: httptest.NewRecorder(), ctx: ctx, frames: make(chan string)}
		progress := state.OperationProgress{ID: "op_test", Kind: "deploy", Status: state.OperationPending, Version: 1}
		go func() {
			defer close(writer.frames)
			streamOperation(ctx, writer, idleOperationStore{progress: progress}, progress)
		}()
		if initial := <-writer.frames; !strings.HasPrefix(initial, "event: operation\n") {
			t.Fatal("watch did not emit the initial snapshot")
		}
		if next := <-writer.frames; next != ": keep-alive\n\n" {
			t.Fatal("idle watch did not send a keep-alive comment")
		}
		cancel()
		if _, ok := <-writer.frames; ok {
			t.Error("canceled watch continued streaming")
		}
	})
}

type idleOperationStore struct {
	adminOperationStore
	progress state.OperationProgress
}

func (s idleOperationStore) GetPublicOperationProgress(context.Context, string) (state.OperationProgress, error) {
	return s.progress, nil
}

type eventRecorder struct {
	*httptest.ResponseRecorder
	ctx    context.Context
	frames chan string
}

func (r *eventRecorder) Flush() {
	select {
	case r.frames <- r.Body.String():
	case <-r.ctx.Done():
	}
	r.Body.Reset()
}
