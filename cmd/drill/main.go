// Command drill runs one bounded operator scenario against the selected local stack.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/drill"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 4*time.Minute)
	defer cancel()
	l, err := drill.Open(func(s string, a ...any) { fmt.Printf(s+"\n", a...) })
	if err != nil {
		return err
	}
	actions := map[string]func(context.Context) error{
		"seed": l.Seed, "drain": l.Drain, "wait": l.Wait, "status": l.Status,
		"demo": l.Demo, "verify": l.Verify, "rollout": l.Rollout, "wake": l.Wake,
	}
	if len(os.Args) != 2 || actions[os.Args[1]] == nil {
		return errors.New("unknown scenario")
	}
	return actions[os.Args[1]](ctx)
}
