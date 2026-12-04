package test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestInitKeepsDefaultInterruptHandling(t *testing.T) {
	dir := t.TempDir()
	binary := filepath.Join(dir, "chmura")
	if out, err := exec.Command("go", "build", "-o", binary, "../cmd/chmura").CombinedOutput(); err != nil {
		t.Fatalf("build chmura: %v\n%s", err, out)
	}
	if err := os.WriteFile(filepath.Join(dir, "Dockerfile"), []byte("FROM scratch\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	defer writer.Close()
	fillInterruptTestPipe(t, writer)

	// A full stdout pipe keeps init running after it writes its manifest.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, "init", dir)
	cmd.Stdout = writer
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	manifest := filepath.Join(dir, "chmura.yaml")
	for {
		if info, err := os.Stat(manifest); err == nil && info.Size() > 0 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("init did not write its manifest")
		case <-time.After(5 * time.Millisecond):
		}
	}
	if err := cmd.Process.Signal(os.Interrupt); err != nil {
		t.Fatal(err)
	}
	var exit *exec.ExitError
	if err := cmd.Wait(); !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGINT {
		t.Fatalf("init did not terminate on SIGINT: %v", err)
	}
}

func fillInterruptTestPipe(t *testing.T, writer *os.File) {
	t.Helper()
	fd := int(writer.Fd())
	if err := syscall.SetNonblock(fd, true); err != nil {
		t.Fatal(err)
	}
	var buffer [4096]byte
	for {
		_, err := syscall.Write(fd, buffer[:])
		if errors.Is(err, syscall.EAGAIN) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := syscall.SetNonblock(fd, false); err != nil {
		t.Fatal(err)
	}
}
