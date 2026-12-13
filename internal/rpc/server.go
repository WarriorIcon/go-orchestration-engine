// Authenticate each agent against its own node and publish plans only after a durable commit.

package rpc

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"errors"
	"net/netip"
	"time"

	pb "github.com/WarriorIcon/go-orchestration-engine/api/worker/v1"
	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
	"github.com/WarriorIcon/go-orchestration-engine/internal/controller"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type Store interface {
	Update(context.Context, func(*cluster.State) error) error
	Snapshot() *cluster.State
}

type Server struct {
	pb.UnimplementedWorkersServer
	Store   Store
	Tokens  map[string]string
	Reports *Batcher
}

func (s *Server) authorized(ctx context.Context, node string) bool {
	v := metadata.ValueFromIncomingContext(ctx, "authorization")
	token := s.Tokens[node]
	return token != "" && len(v) == 1 && subtle.ConstantTimeCompare([]byte(v[0]), []byte("Bearer "+token)) == 1
}

func (s *Server) Register(ctx context.Context, r *pb.Registration) (*pb.Session, error) {
	if !s.authorized(ctx, r.Node) {
		return nil, status.Error(codes.Unauthenticated, "invalid node credential")
	}
	if len(r.BootId) < 16 || len(r.BootId) > 80 {
		return nil, status.Error(codes.InvalidArgument, "invalid boot identity")
	}
	out := new(pb.Session)
	err := s.Store.Update(ctx, func(st *cluster.State) error {
		w := st.Workers[r.Node]
		if w == nil {
			return errors.New("unknown worker")
		}
		if w.BootID != r.BootId {
			// A delayed retry from a retired process cannot evict a live session.
			if w.RetiredBoots[r.BootId] {
				return status.Error(codes.FailedPrecondition, "retired boot identity")
			}
			if w.BootID != "" {
				if w.RetiredBoots == nil {
					w.RetiredBoots = make(map[string]bool)
				}
				w.RetiredBoots[w.BootID] = true
			}
			w.Session = rand.Text()
			w.BootID = r.BootId
			w.Sequence = 0
			for _, a := range st.Allocations {
				if a.Node == w.ID {
					a.Fresh = time.Time{}
					a.Observation.Ready = false
					a.Observation.Probe = 0
				}
			}
			st.Record(time.Now().UTC(), "", "register", w.ID, "")
		}
		out.Id = w.Session
		return nil
	})
	if status.Code(err) == codes.FailedPrecondition {
		return nil, err
	}
	if err != nil {
		return nil, status.Error(codes.Unavailable, "registration unavailable")
	}
	return out, nil
}

func (s *Server) Sync(ctx context.Context, r *pb.Report) (*pb.Plan, error) {
	now := time.Now().UTC()
	if !s.authorized(ctx, r.Node) {
		return nil, status.Error(codes.Unauthenticated, "invalid node credential")
	}
	if r.Session == "" || r.Sequence <= 0 || len(r.Inventory) > 512 {
		return nil, status.Error(codes.InvalidArgument, "invalid inventory")
	}
	for _, o := range r.Inventory {
		if addr := o.GetAddress(); addr != "" {
			a, err := netip.ParseAddrPort(addr)
			if err != nil || a.Addr().String() != "127.0.0.1" || a.Port() == 0 {
				return nil, status.Error(codes.InvalidArgument, "non-local address")
			}
		}
	}
	item := &pending{ctx: ctx, report: decodeReport(r), at: now, done: make(chan error, 1)}
	if s.Reports == nil {
		commit(ctx, s.Store, []*pending{item})
	} else {
		select {
		case s.Reports.queue <- item:
		default:
			return nil, status.Error(codes.ResourceExhausted, "worker queue full")
		}
	}
	select {
	case err := <-item.done:
		if err != nil {
			return nil, err
		}
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	st := s.Store.Snapshot()
	w := st.Workers[r.Node]
	if w == nil || w.Session != r.Session || w.Sequence != r.Sequence {
		return nil, status.Error(codes.Aborted, "newer report already accepted")
	}
	return encodePlan(controller.Plan(st, r.Node)), nil
}
