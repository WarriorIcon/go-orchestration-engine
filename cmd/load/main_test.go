// These tests check database isolation, reporting schedules and the real loopback gRPC boundary.

package main

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	pb "github.com/WarriorIcon/go-orchestration-engine/api/worker/v1"
	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
	"github.com/WarriorIcon/go-orchestration-engine/internal/rpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
)

func TestBenchDatabaseGuard(t *testing.T) {
	const id = "orch-bench-0123456789abcdef"
	dsn := "postgres://postgres:" + strings.Repeat("0", 48) + "@127.0.0.1:50000/" + id + "?sslmode=disable&connect_timeout=2"
	if !allowed(id, dsn) {
		t.Fatal("expected a run-scoped loopback DSN")
	}
	for _, bad := range []string{"", dsn + "&host=example.org", dsn + "&dbname=postgres", strings.Replace(dsn, id, "postgres", 1),
		strings.Replace(dsn, "127.0.0.1", "example.org", 1), strings.Replace(dsn, "50000", "0", 1),
		strings.Replace(dsn, "50000", "70000", 1)} {
		if allowed(id, bad) {
			t.Error("accepted an unscoped DSN")
		}
	}
	if allowed("orch-bench-0123456789abcdee", dsn) || allowed("", dsn) {
		t.Fatal("accepted a different run")
	}
}

func TestScheduleAndBounds(t *testing.T) {
	cfg := config{workers: 4, rounds: 2, mode: "staggered"}
	if !cfg.valid() || cfg.offset(3, 1) != 3500*time.Millisecond {
		t.Fatal("staggered schedule changed")
	}
	cfg.mode = "burst"
	if cfg.offset(3, 1) != 2*time.Second {
		t.Fatal("burst schedule changed")
	}
	for _, bad := range []config{{"burst", 0, 1}, {"staggered", 1001, 1}, {"other", 10, 2}, {"burst", 1, 31}} {
		if bad.valid() {
			t.Fatalf("accepted %+v", bad)
		}
	}
}

func TestDeadlineAccounting(t *testing.T) {
	samples := []sample{{code: codes.Unavailable}, {code: codes.DeadlineExceeded}}
	for i := 100; i > 0; i-- {
		samples = append(samples, sample{code: codes.OK, latency: time.Duration(i) * time.Millisecond})
	}
	got := summarize(samples, period)
	if got.total != 102 || got.completed != 100 || got.deadlines != 1 || got.other != 1 || got.p99 != 99*time.Millisecond {
		t.Fatalf("inconsistent report: %+v", got)
	}
}

// Exercise one request at a time without requiring PostgreSQL for unit tests.
type testStore struct{ state *cluster.State }

func (s testStore) Snapshot() *cluster.State { return s.state }
func (s testStore) Update(_ context.Context, apply func(*cluster.State) error) error {
	return apply(s.state)
}

func TestSyncUsesAuthenticatedLoopback(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	state := cluster.New(time.Now())
	state.Workers["A"].Session = "session"
	server := grpc.NewServer(grpc.WaitForHandlers(true))
	pb.RegisterWorkersServer(server, &rpc.Server{Store: testStore{state}, Tokens: map[string]string{"A": "credential"}})
	done := make(chan struct{})
	go func() { defer close(done); _ = server.Serve(listener) }()
	defer func() { server.Stop(); <-done }()
	conn, err := grpc.NewClient("passthrough:///"+listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithNoProxy())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := pb.NewWorkersClient(conn)
	cfg := config{mode: "burst", workers: 1, rounds: 1}
	a := agent{node: "A", token: "credential", session: "session"}
	got, err := measure(t.Context(), cfg, client, []agent{a})
	if err != nil || got.completed != 1 || got.window != period {
		t.Fatalf("unexpected report: %+v %v", got, err)
	}
	a.token = "wrong"
	if got := send(t.Context(), client, time.Now(), a, 2); got.code != codes.Unauthenticated {
		t.Fatalf("authentication error incorrectly counted: %+v", got)
	}
}
