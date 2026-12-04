// Command chmura is the Chmura CLI — the primary interface to an installation.
package main

import (
	"context"
	"os"
	"os/signal"

	"github.com/daropotter/chmura/internal/cli"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	code := cli.ExecuteContext(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}
