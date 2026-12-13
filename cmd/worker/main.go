// Command worker joins one logical node and runs its exclusive local executor.
package main

import (
	"context"
	"errors"
	"log"
	"net/netip"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	pb "github.com/WarriorIcon/go-orchestration-engine/api/worker/v1"
	"github.com/WarriorIcon/go-orchestration-engine/internal/docker"
	"github.com/WarriorIcon/go-orchestration-engine/internal/rpc"
	"github.com/WarriorIcon/go-orchestration-engine/internal/worker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	dir, node, token := os.Getenv("AGENT_DIR"), os.Getenv("NODE"), os.Getenv("AGENT_TOKEN")
	addr, err := netip.ParseAddrPort(os.Getenv("RPC_ADDR"))
	if err != nil || !addr.Addr().IsLoopback() || addr.Port() == 0 || len(token) < 24 || dir == "" {
		return errors.New("invalid worker configuration")
	}
	runtime, err := docker.New(os.Getenv("RUN_ID"), node, os.Getenv("WEB_IMAGE"), os.Getenv("DB_IMAGE"), os.Getenv("WRITER_PASSWORD"))
	if err != nil {
		return err
	}
	agent, err := worker.New(dir, runtime)
	if err != nil {
		return err
	}
	defer agent.Close()
	conn, err := grpc.NewClient("passthrough:///"+addr.String(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithNoProxy())
	if err != nil {
		return err
	}
	defer conn.Close()
	client := rpc.Client{Agent: agent, Node: node, Token: token, Remote: pb.NewWorkersClient(conn),
		Paused: func() bool { _, err := os.Stat(filepath.Join(dir, "partition")); return err == nil },
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	done := make(chan error, 2)
	go func() { done <- agent.Run(ctx) }()
	go func() { done <- client.Run(ctx) }()
	err = <-done
	stop()
	return errors.Join(err, <-done)
}
