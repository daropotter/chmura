package apiclient

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/api"
)

func TestWatchOperationOutlivesRequestTimeout(t *testing.T) {
	const requestTimeout = 500 * time.Millisecond
	fixture := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "event: operation\ndata: {\"operation-id\":\"op_test\",\"kind\":\"deploy\",\"status\":\"pending\",\"version\":1}\n\n")
		if err := http.NewResponseController(w).Flush(); err != nil {
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-time.After(2 * requestTimeout):
		}
		_, _ = fmt.Fprint(w, "event: operation\ndata: {\"operation-id\":\"op_test\",\"kind\":\"deploy\",\"status\":\"succeeded\",\"version\":3}\n\n")
	}))
	defer fixture.Close()
	transport := fixture.Client()
	transport.Timeout = requestTimeout
	client, err := New(fixture.URL, transport)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var snapshots []api.OperationSnapshot
	result, err := client.WatchOperation(ctx, "op_test", strings.Repeat("a", 64), func(snapshot api.OperationSnapshot) error {
		snapshots = append(snapshots, snapshot)
		return nil
	}, nil)
	if err != nil || len(snapshots) != 2 || result.Status != "succeeded" {
		t.Fatalf("watch did not reach a terminal snapshot after the ordinary timeout: %v", err)
	}
}

func TestWatchOperationStopsWhenStreamGoesIdle(t *testing.T) {
	const idleTimeout = 300 * time.Millisecond
	closed := make(chan struct{})
	fixture := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(closed)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "event: operation\ndata: {\"operation-id\":\"op_test\",\"kind\":\"deploy\",\"status\":\"pending\",\"version\":1}\n\n")
		_ = http.NewResponseController(w).Flush()
		<-r.Context().Done()
	}))
	defer fixture.Close()
	client, err := New(fixture.URL, fixture.Client())
	if err != nil {
		t.Fatal(err)
	}
	client.operationIdleTimeout = idleTimeout
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	watchDone := make(chan error, 1)
	go func() {
		_, err := client.WatchOperation(ctx, "op_test", strings.Repeat("a", 64), func(api.OperationSnapshot) error {
			return nil
		}, nil)
		watchDone <- err
	}()
	select {
	case err := <-watchDone:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("idle watch error = %v, want deadline exceeded", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("watch did not stop after the stream went idle")
	}
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("server retained the idle watch")
	}
}

func TestWatchOperationKeepAliveRenewsIdleTimeout(t *testing.T) {
	const idleTimeout = 500 * time.Millisecond
	const frameDelay = 300 * time.Millisecond
	fixture := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "event: operation\ndata: {\"operation-id\":\"op_test\",\"kind\":\"deploy\",\"status\":\"pending\",\"version\":1}\n\n")
		if err := http.NewResponseController(w).Flush(); err != nil {
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-time.After(frameDelay):
		}
		_, _ = fmt.Fprint(w, ": keep-alive\n\n")
		if err := http.NewResponseController(w).Flush(); err != nil {
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-time.After(frameDelay):
		}
		_, _ = fmt.Fprint(w, "event: operation\ndata: {\"operation-id\":\"op_test\",\"kind\":\"deploy\",\"status\":\"succeeded\",\"version\":3}\n\n")
	}))
	defer fixture.Close()
	client, err := New(fixture.URL, fixture.Client())
	if err != nil {
		t.Fatal(err)
	}
	client.operationIdleTimeout = idleTimeout
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result, err := client.WatchOperation(ctx, "op_test", strings.Repeat("a", 64), func(api.OperationSnapshot) error {
		return nil
	}, nil)
	if err != nil || result.Status != "succeeded" {
		t.Fatalf("comment keep-alive did not renew the idle deadline: %v", err)
	}
}

func TestWatchOperationCancelsOpenStream(t *testing.T) {
	closed := make(chan struct{})
	fixture := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(closed)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "event: operation\ndata: {\"operation-id\":\"op_test\",\"kind\":\"deploy\",\"status\":\"pending\",\"version\":1}\n\n")
		_ = http.NewResponseController(w).Flush()
		<-r.Context().Done()
	}))
	defer fixture.Close()
	client, err := New(fixture.URL, fixture.Client())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = client.WatchOperation(ctx, "op_test", strings.Repeat("a", 64), func(api.OperationSnapshot) error {
		cancel()
		return nil
	}, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("watch lost the cancellation cause: %v", err)
	}
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("server retained the canceled watch")
	}
}
