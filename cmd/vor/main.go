// Command vor is the one program of Vör. The first argument chooses what it does.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"slices"
	"syscall"

	"github.com/iRavenIO/odin/pkg/version"
	"github.com/iRavenIO/vor/internal/app"
)

func main() {
	var command string
	if len(os.Args) == 2 {
		command = os.Args[1]
	}
	switch {
	case command == "version":
		fmt.Println(version.Release)
		return
	case command == app.Migrate || command == app.Reindex || slices.Contains(app.Services, command):
	default:
		fmt.Fprintln(os.Stderr, "usage: vor ingest|query|migrate|reindex|version")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	err := app.Run(ctx, command)
	stop()
	switch {
	case err == nil:
	case errors.Is(err, app.ErrRefused):
		fmt.Fprintln(os.Stderr, "vor:", err)
		os.Exit(version.ExitRefused)
	default:
		fmt.Fprintln(os.Stderr, "vor:", err)
		os.Exit(1)
	}
}
