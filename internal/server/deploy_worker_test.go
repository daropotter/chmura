package server_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/engine/k3s"
	"github.com/daropotter/chmura/internal/server"
	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/supervision"
)

func TestDeployWorkerReportsScanFailureAndRetriesUntilCanceled(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	unavailable := errors.New("state temporarily unavailable")
	source := &deployWorkScan{unavailable: unavailable, cancel: cancel}
	worker := server.DeployWorker{
		Store: source, Slots: &supervision.SlotRunner{},
		Runtime: func(context.Context, string) (k3s.Supervisor, error) {
			t.Fatal("empty scan selected a runtime")
			return k3s.Supervisor{}, nil
		},
		Place: func(context.Context, server.PreparedDeploy) (k3s.InstanceRequest, error) {
			t.Fatal("empty scan attempted placement")
			return k3s.InstanceRequest{}, nil
		},
	}
	reported := 0
	err := worker.Run(ctx, time.Millisecond, func(err error) {
		if !errors.Is(err, unavailable) {
			t.Fatalf("unexpected worker error: %v", err)
		}
		reported++
	})
	if !errors.Is(err, context.Canceled) || source.scans != 2 || reported != 1 {
		t.Fatalf("worker lifecycle: scans=%d reported=%d error=%v", source.scans, reported, err)
	}
}

type deployWorkScan struct {
	server.DeployWorkerStore
	unavailable error
	cancel      context.CancelFunc
	scans       int
}

func (s *deployWorkScan) ListDeployWork(context.Context, string) ([]state.DeployWork, error) {
	s.scans++
	if s.scans == 1 {
		return nil, s.unavailable
	}
	s.cancel()
	return nil, nil
}
