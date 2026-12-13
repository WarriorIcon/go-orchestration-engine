// Share one durable commit among reports already queued while the previous commit ran.

package rpc

import (
	"context"
	"errors"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
	"github.com/WarriorIcon/go-orchestration-engine/internal/controller"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type pending struct {
	ctx    context.Context
	at     time.Time
	report cluster.Report
	done   chan error
}

type Batcher struct {
	store Store
	queue chan *pending
}

func NewBatcher(store Store) *Batcher {
	return &Batcher{store: store, queue: make(chan *pending, 64)}
}

// Run has one consumer. It never sleeps to fill a batch or holds an open
// transaction waiting for a client. Limit each turn so API writes get time.
func (b *Batcher) Run(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case head := <-b.queue:
			group := []*pending{head}
			for range min(len(b.queue), 31) {
				group = append(group, <-b.queue)
			}
			commit(ctx, b.store, group)
		}
	}
}

var errNoReports = errors.New("no reports accepted")

func commit(parent context.Context, store Store, items []*pending) {
	ctx, cancel := context.WithTimeout(parent, time.Second)
	defer cancel()
	rejected := make([]error, len(items))
	err := store.Update(ctx, func(s *cluster.State) error {
		valid := 0
		for i, p := range items {
			// Report validates the entire message before applying any observation.
			// Each rejected item leaves the other workers' progress intact.
			switch {
			case p.ctx.Err() != nil || time.Since(p.at) >= time.Second:
				rejected[i] = status.Error(codes.DeadlineExceeded, "expired inventory")
			case controller.Report(s, p.report, p.at) != nil:
				rejected[i] = status.Error(codes.FailedPrecondition, "stale or invalid report")
			default:
				valid++
			}
		}
		if valid == 0 {
			return errNoReports
		}
		return nil
	})
	for i, p := range items {
		failure := rejected[i]
		// Rejection may depend on an earlier item in this transaction.
		// A rollback also invalidates that provisional decision.
		if err != nil && !errors.Is(err, errNoReports) {
			failure = status.Error(codes.Unavailable, "unable to persist report")
		}
		// A canceled caller cannot block the rest of the group.
		p.done <- failure
	}
}
