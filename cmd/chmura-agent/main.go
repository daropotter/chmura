// Command chmura-agent is the Chmura cluster agent — it dials out to the
// control plane over mTLS and reconciles the last assigned state.
package main

import (
	"context"
	"os"
	"os/signal"

	"github.com/daropotter/chmura/internal/agentcmd"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	code := agentcmd.Execute(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}
