// Verify independent rejection, bounded admission and commit-before-reply under grouped reports.

package rpc

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	pb "github.com/WarriorIcon/go-orchestration-engine/api/worker/v1"
	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type recordingStore struct {
	*cluster.State
	writes int
	finish func() error
}

func (s *recordingStore) Snapshot() *cluster.State { return s.State }
func (s *recordingStore) Update(ctx context.Context, fn func(*cluster.State) error) error {
	if err := fn(s.State); err != nil {
		return err
	}
	if s.finish != nil {
		if err := s.finish(); err != nil {
			return err
		}
	}
	s.writes++
	return nil
}

func item(node string, seq int64) *pending {
	return &pending{at: time.Now(), ctx: context.Background(), report: cluster.Report{Node: node, Session: "live", Sequence: seq}, done: make(chan error, 1)}
}

func TestGroupedValidation(t *testing.T) {
	store := &recordingStore{State: cluster.New(time.Now())}
	for _, w := range store.Workers {
		w.Session = "live"
	}
	batch := NewBatcher(store)
	group := []*pending{item("A", 1), item("A", 1), item("C", 1), item("B", 1)}
	group[2].at = time.Now().Add(-2 * time.Second)
	for _, p := range group {
		batch.queue <- p
	}
	store.finish = func() error {
		for _, p := range group {
			if len(p.done) != 0 {
				t.Error("reply delivered before commit")
			}
		}
		return nil
	}
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	stopped := make(chan error, 1)
	go func() { stopped <- batch.Run(ctx) }()
	for i, want := range []codes.Code{codes.OK, codes.FailedPrecondition, codes.DeadlineExceeded, codes.OK} {
		select {
		case got := <-group[i].done:
			if status.Code(got) != want {
				t.Errorf("item %d: got %v, want %v", i, got, want)
			}
		case <-time.After(time.Second):
			t.Fatal("missing batch result")
		}
	}
	stop()
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
	if store.writes != 1 || !store.Workers["C"].LastSeen.IsZero() || store.Workers["B"].Sequence != 1 {
		t.Fatal("incorrect group commit")
	}
}

func TestCommitFailureAndQueueLimit(t *testing.T) {
	store := &recordingStore{State: cluster.New(time.Now()), finish: func() error { return errors.New("lost SQL confirmation") }}
	a, b := item("A", 1), item("B", 1)
	store.Workers["A"].Session = "live"
	store.Workers["B"].Session = "live"
	duplicate := item("A", 1)
	group := []*pending{a, duplicate, b}
	commit(t.Context(), store, group)
	for _, p := range group {
		if status.Code(<-p.done) != codes.Unavailable {
			t.Fatal("treated provisional decision as committed")
		}
	}
	expired := item("C", 2)
	expired.at = time.Now().Add(-2 * time.Second)
	commit(t.Context(), store, []*pending{expired})
	if status.Code(<-expired.done) != codes.DeadlineExceeded {
		t.Fatal("expired report should not require a commit")
	}
	server := &Server{Tokens: map[string]string{"A": "test"}, Store: store, Reports: NewBatcher(store)}
	for range cap(server.Reports.queue) {
		server.Reports.queue <- item("A", 1)
	}
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs("authorization", "Bearer test"))
	if _, err := server.Sync(ctx, encodeReport(a.report)); status.Code(err) != codes.ResourceExhausted {
		t.Fatal(err)
	}
}

func TestSessionRotationAndWrongWorker(t *testing.T) {
	store := &recordingStore{State: cluster.New(time.Now())}
	server := &Server{Store: store, Tokens: map[string]string{"A": "test", "B": "different"}}
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs("authorization", "Bearer test"))
	req := &pb.Registration{Node: "A", BootId: "first-boot-id-0001"}
	previous, err := server.Register(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	retry, err := server.Register(ctx, req)
	if err != nil || previous.Id != retry.Id {
		t.Fatal("registration replay changed session")
	}
	req.BootId = "second-boot-id-0002"
	current, err := server.Register(ctx, req)
	if err != nil || current.Id == previous.Id {
		t.Fatal("agent restart reused session")
	}
	delayed := &pb.Registration{Node: "A", BootId: "first-boot-id-0001"}
	if _, err := server.Register(ctx, delayed); status.Code(err) != codes.FailedPrecondition || store.Workers["A"].Session != current.Id {
		t.Fatal("retired registration displaced the new session")
	}
	msg := &pb.Report{Node: "A", Session: previous.Id, Sequence: 2}
	if _, err = server.Sync(ctx, msg); status.Code(err) != codes.FailedPrecondition {
		t.Fatal(err)
	}
	msg.Node = "B"
	if _, err = server.Sync(ctx, msg); status.Code(err) != codes.Unauthenticated {
		t.Fatal(err)
	}
	msg.Node, msg.Session = "A", current.Id
	msg.Inventory = []*pb.Observation{{Id: "q", Address: "10.1.1.2:8080"}}
	if _, err = server.Sync(ctx, msg); status.Code(err) != codes.InvalidArgument {
		t.Fatal(err)
	}
	if !store.Workers["A"].LastSeen.IsZero() {
		t.Fatal("bad request extended worker lifetime")
	}
}

func TestCodecPreservesIdentity(t *testing.T) {
	p := cluster.Plan{Node: "A", Session: "s", Sequence: 20, Version: 42, Assignments: []cluster.Assignment{
		{ID: "a1", UID: "u", Slot: 1, Node: "A", Generation: 2, Action: "stop", StopVersion: 42, Initialize: true,
			Spec: cluster.Spec{Kind: "writer", Revision: "v1", Replicas: 1, CPU: 1500, Memory: 1536, Volume: "V1", Policy: "pack"}},
	}}
	if !reflect.DeepEqual(p, decodePlan(encodePlan(p))) {
		t.Fatal("plan changed in transit")
	}
	r := cluster.Report{Node: "A", Session: "s", Sequence: 21, Applied: 42, Inventory: []cluster.Observation{
		{ID: "a1", RuntimeID: "container", Stopped: true, StopVersion: 42, Probe: 18},
		{ID: "a2", Stopped: true, StopVersion: 41, UnusedGrant: true},
	}}
	if !reflect.DeepEqual(r, decodeReport(encodeReport(r))) {
		t.Fatal("report changed in transit")
	}
	if fatalRPC(context.DeadlineExceeded) || !fatalRPC(status.Error(codes.Unauthenticated, "wrong identity")) {
		t.Fatal("unexpected retry classification")
	}
}
