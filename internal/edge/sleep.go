// Serialize idle transitions and bound the requests waiting for a cold start.

package edge

import (
	"context"
	"errors"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
)

const (
	idlePeriod  = time.Minute
	waitLimit   = 32
	wakeTimeout = 5 * time.Second
)

var errChanged = errors.New("sleep decision superseded")

func canSleep(w *cluster.Workload) bool {
	return w != nil && w.Spec.Kind == cluster.Web && w.Spec.Sleep && w.Spec.Replicas == 1 && !w.Paused
}

// Tick runs in the controller's periodic loop. Close admission before
// committing sleep. Racing requests can then join one wake after the stop.
func (p *Proxy) Tick(ctx context.Context) error {
	p.mu.Lock()
	now := time.Now()
	s := p.store.Snapshot()
	for uid := range p.next {
		if w := s.Workloads[uid]; w == nil || w.Deleted {
			delete(p.next, uid)
		}
	}
	w := s.Find("web")
	if !canSleep(w) || w.Sleeping || p.active != 0 || p.waiting != 0 || p.changing ||
		now.Sub(p.lastDemand) < idlePeriod || now.Sub(w.LastDemand) < idlePeriod {
		p.mu.Unlock()
		return nil
	}
	for _, a := range s.Allocations {
		if a.UID == w.UID && Routable(s, a, now) && a.Spec.Revision == w.Spec.Revision {
			p.changing = true
			p.mu.Unlock()
			return p.transition(ctx, w, true)
		}
	}
	p.mu.Unlock()
	return nil
}

func (p *Proxy) transition(ctx context.Context, expected *cluster.Workload, sleep bool) error {
	err := p.store.Update(ctx, func(s *cluster.State) error {
		w := s.Find("web")
		if !canSleep(w) || w.UID != expected.UID || w.Generation != expected.Generation || w.Sleeping == sleep {
			return errChanged
		}
		now := time.Now().UTC()
		w.Sleeping = sleep
		if sleep {
			s.Record(now, w.UID, "sleep", "Idle", "")
		} else {
			w.LastDemand = now
			s.Record(now, w.UID, "wake", "IncomingGET", "")
		}
		return nil
	})
	p.mu.Lock()
	p.changing = false
	p.mu.Unlock()
	if errors.Is(err, errChanged) {
		return nil
	}
	return err
}

func (p *Proxy) admit(ctx context.Context, name string) (*cluster.State, *cluster.Allocation) {
	var expected *cluster.Workload
	p.mu.Lock()
	defer p.mu.Unlock()
	for {
		s := p.store.Snapshot()
		w := s.Find(name)
		if ctx.Err() != nil || w == nil || w.Spec.Kind != cluster.Web || w.Spec.Replicas == 0 ||
			(expected != nil && (w.UID != expected.UID || w.Generation != expected.Generation)) {
			return nil, nil
		}
		if name != "web" || !p.changing {
			if a := p.choose(s, w, time.Now()); a != nil {
				if name == "web" {
					p.active++
				}
				return s, a
			}
		}
		if name != "web" || !canSleep(w) {
			return nil, nil
		}
		if expected == nil {
			if p.waiting >= waitLimit {
				return nil, nil
			}
			p.waiting++
			defer func() { p.waiting-- }()
			expected = w
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, wakeTimeout)
			defer cancel()
		}
		if w.Sleeping && !p.changing {
			p.changing = true
			p.mu.Unlock()
			err := p.transition(ctx, w, false)
			p.mu.Lock()
			if err != nil {
				return nil, nil
			}
			continue
		}
		p.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-time.After(50 * time.Millisecond):
		}
		p.mu.Lock()
	}
}
