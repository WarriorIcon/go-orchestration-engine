// Command control hosts the operator API, worker gRPC server, reconciliation clock and HTTP proxy.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	pb "github.com/WarriorIcon/go-orchestration-engine/api/worker/v1"
	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
	"github.com/WarriorIcon/go-orchestration-engine/internal/controller"
	"github.com/WarriorIcon/go-orchestration-engine/internal/edge"
	"github.com/WarriorIcon/go-orchestration-engine/internal/httpapi"
	"github.com/WarriorIcon/go-orchestration-engine/internal/postgres"
	"github.com/WarriorIcon/go-orchestration-engine/internal/rpc"
	"google.golang.org/grpc"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

// Every durable change, including a clock tick, runs the same decision function.
type service struct {
	*postgres.Store
	metrics counters
}

func (s *service) Update(ctx context.Context, fn func(*cluster.State) error) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	start := time.Now()
	err := s.Transact(ctx, func(st *cluster.State) error {
		if err := fn(st); err != nil {
			return err
		}
		_, err := os.Stat("suspend")
		switch {
		case err == nil:
			controller.Suspend(st, time.Now().UTC())
		case os.IsNotExist(err):
			controller.Reconcile(st, time.Now().UTC())
		default:
			return err
		}
		return nil
	})
	s.metrics.record(time.Since(start), err)
	return err
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	operator, dsn := os.Getenv("OPERATOR_TOKEN"), os.Getenv("DATABASE_URL")
	if len(operator) < 24 || dsn == "" {
		return errors.New("missing operator or database configuration")
	}
	tokens := make(map[string]string)
	for _, id := range []string{"A", "B", "C"} {
		t := os.Getenv("TOKEN_" + id)
		if len(t) < 24 {
			return fmt.Errorf("missing token for node %s", id)
		}
		tokens[id] = t
	}
	listeners := map[string]net.Listener{}
	for _, key := range []string{"API_ADDR", "PROXY_ADDR", "RPC_ADDR"} {
		addr, err := netip.ParseAddrPort(os.Getenv(key))
		if err != nil || !addr.Addr().IsLoopback() || addr.Port() == 0 {
			return fmt.Errorf("expected numeric loopback address for %s", key)
		}
		ln, err := net.Listen("tcp", addr.String())
		if err != nil {
			return err
		}
		defer ln.Close()
		listeners[key] = ln
	}
	initCtx, finish := context.WithTimeout(ctx, 10*time.Second)
	db, err := postgres.Open(initCtx, dsn)
	finish()
	if err != nil {
		return fmt.Errorf("open control store: %w", err)
	}
	defer db.Close()
	svc := &service{Store: db}
	proxy := edge.New(svc)
	ops := http.NewServeMux()
	ops.Handle("/", httpapi.New(svc, operator))
	ops.Handle("GET /metrics", svc.metrics.handler(svc, operator))
	api, web := httpServer(ops), httpServer(svc.metrics.observeHTTP(proxy))
	gs := grpc.NewServer(grpc.MaxRecvMsgSize(1<<20), grpc.MaxConcurrentStreams(32), grpc.WaitForHandlers(true))
	reports := rpc.NewBatcher(svc)
	pb.RegisterWorkersServer(gs, &rpc.Server{Store: svc, Tokens: tokens, Reports: reports})
	var wg sync.WaitGroup
	done := make(chan error, 5)
	start := func(fn func() error) { wg.Go(func() { done <- fn() }) }
	start(func() error { return reports.Run(ctx) })
	start(func() error { return api.Serve(listeners["API_ADDR"]) })
	start(func() error { return web.Serve(listeners["PROXY_ADDR"]) })
	start(func() error { return gs.Serve(listeners["RPC_ADDR"]) })
	start(func() error {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return nil
			case <-ticker.C:
				if err := svc.Update(ctx, func(*cluster.State) error { return nil }); err != nil {
					if errors.Is(err, postgres.ErrSuperseded) {
						return err
					}
					if ctx.Err() == nil {
						slog.Warn("control store unavailable, plans frozen")
					}
					continue
				}
				if err := proxy.Tick(ctx); err != nil && ctx.Err() == nil {
					slog.Warn("sleep transition deferred")
				}
			}
		}
	})
	select {
	case <-ctx.Done():
	case err = <-done:
	}
	stop()
	gs.Stop()
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, server := range []*http.Server{api, web} {
		if e := server.Shutdown(shutdown); e != nil {
			server.Close()
		}
	}
	wg.Wait()
	return err
}

func httpServer(h http.Handler) *http.Server {
	return &http.Server{Handler: h, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 6 * time.Second, WriteTimeout: 12 * time.Second, IdleTimeout: 20 * time.Second, MaxHeaderBytes: 16 << 10}
}
