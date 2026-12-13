// Command load measures authenticated loopback Sync calls against a disposable PostgreSQL store.
package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"regexp"
	"strconv"
	"syscall"
	"time"

	pb "github.com/WarriorIcon/go-orchestration-engine/api/worker/v1"
	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
	"github.com/WarriorIcon/go-orchestration-engine/internal/controller"
	"github.com/WarriorIcon/go-orchestration-engine/internal/postgres"
	"github.com/WarriorIcon/go-orchestration-engine/internal/rpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	var cfg config
	flag.IntVar(&cfg.workers, "workers", 100, "simulated workers (1 to 1000)")
	flag.IntVar(&cfg.rounds, "rounds", 3, "two-second reporting windows (1 to 30)")
	flag.StringVar(&cfg.mode, "mode", "staggered", "staggered or burst")
	batch := flag.Bool("batch", true, "combine pending reports in a single commit")
	flag.Parse()
	if err := run(cfg, *batch); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(cfg config, batch bool) error {
	if !cfg.valid() || flag.NArg() != 0 {
		return errors.New("invalid benchmark settings, see -help")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	db, err := openStore(ctx, os.Getenv("ORCH_BENCH_RUN"), os.Getenv("ORCH_BENCH_DSN"))
	if err != nil {
		return err
	}
	defer db.Close()
	agents, tokens, err := seed(ctx, db, cfg.workers)
	if err != nil {
		return errors.New("benchmark seed failed")
	}

	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return err
	}
	defer listener.Close()
	server := grpc.NewServer(grpc.MaxConcurrentStreams(32), grpc.MaxRecvMsgSize(1<<20), grpc.WaitForHandlers(true))
	handler := &rpc.Server{Store: service{db}, Tokens: tokens}
	if batch {
		handler.Reports = rpc.NewBatcher(handler.Store)
		done := make(chan struct{})
		go func() { defer close(done); _ = handler.Reports.Run(ctx) }()
		defer func() { cancel(); <-done }()
	}
	pb.RegisterWorkersServer(server, handler)
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	defer func() { server.Stop(); <-done }()
	conn, err := grpc.NewClient("passthrough:///"+listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithNoProxy(), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	report, err := measure(ctx, cfg, pb.NewWorkersClient(conn), agents)
	if err != nil {
		return err
	}
	fmt.Printf("group commits=%v\n", batch)
	report.print(os.Stdout, cfg)
	return nil
}

// Only the wrapper's random database name and numeric loopback address are
// allowed. In particular, reject query parameters that override host or dbname.
var benchDSN = regexp.MustCompile(`^postgres://postgres:[A-Za-z0-9_-]{24,128}@127\.0\.0\.1:([0-9]{1,5})/(orch-bench-[0-9a-f]{16})\?sslmode=disable(&connect_timeout=2)?$`)

func allowed(runID, dsn string) bool {
	match := benchDSN.FindStringSubmatch(dsn)
	if len(match) == 0 || match[2] != runID {
		return false
	}
	port, err := strconv.Atoi(match[1])
	return err == nil && port > 0 && port <= 65535
}

func openStore(parent context.Context, runID, dsn string) (*postgres.Store, error) {
	if !allowed(runID, dsn) {
		return nil, errors.New("expected a disposable database from make bench")
	}
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	// Open claims a controller term. Check the database identity and absence
	// of application tables first, then reject concurrent use with a unique table.
	check, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, errors.New("invalid benchmark connection")
	}
	defer check.Close()
	var empty bool
	err = check.QueryRowContext(ctx, `SELECT current_database() = $1 AND NOT EXISTS (
		SELECT 1 FROM pg_catalog.pg_tables
		WHERE schemaname NOT IN ('pg_catalog','information_schema')
	)`, runID).Scan(&empty)
	if err != nil || !empty {
		return nil, errors.New("refusing a non-empty or unverified database")
	}
	if _, err := check.ExecContext(ctx, "CREATE TABLE public.orch_bench_guard (id int PRIMARY KEY)"); err != nil {
		return nil, errors.New("benchmark database already claimed or unavailable")
	}
	db, err := postgres.Open(ctx, dsn)
	if err != nil {
		return nil, errors.New("benchmark store initialization failed")
	}
	return db, nil
}

type service struct{ *postgres.Store }

func (s service) Update(ctx context.Context, apply func(*cluster.State) error) error {
	return s.Transact(ctx, func(st *cluster.State) error {
		if err := apply(st); err != nil {
			return err
		}
		controller.Reconcile(st, time.Now().UTC())
		return nil
	})
}

func seed(parent context.Context, db *postgres.Store, count int) ([]agent, map[string]string, error) {
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	agents := make([]agent, count)
	tokens := make(map[string]string, count)
	err := db.Transact(ctx, func(s *cluster.State) error {
		s.Workers = make(map[string]*cluster.Worker, count)
		for i := range agents {
			a := agent{node: fmt.Sprintf("bench-%04d", i), token: rand.Text(), session: rand.Text()}
			agents[i], tokens[a.node] = a, a.token
			s.Workers[a.node] = &cluster.Worker{ID: a.node, Session: a.session, CPU: 2000, Memory: 2048}
		}
		return nil
	})
	return agents, tokens, err
}
