// Observe continuous HTTP traffic during a healthy upgrade and a failed candidate.

package drill

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
)

func (l *Lab) Rollout(ctx context.Context) error {
	if err := l.Wait(ctx); err != nil {
		return err
	}
	s, err := l.State(ctx)
	if err != nil {
		return err
	}
	web := s.Find("web")
	if web == nil || web.Paused || web.Spec.Replicas != 2 || web.Spec.Revision == "broken" {
		return errors.New("rollout requires two healthy web replicas")
	}
	spec := web.Spec
	if spec.Revision == "v1" {
		spec.Revision = "v2"
	} else {
		spec.Revision = "v1"
	}
	if err := l.put(ctx, "web", spec, web); err != nil {
		return err
	}
	healthy, err := l.observeRollout(ctx, web, spec.Revision)
	if err != nil {
		return err
	}
	return l.rejectBroken(ctx, healthy)
}

// Restore only the generation created by our deliberate fault. An interrupted
// watch must not leave a broken goal or overwrite another operator's update.
func (l *Lab) rejectBroken(ctx context.Context, healthy *cluster.Workload) (result error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	next := healthy.Spec
	next.Revision = "broken"
	key := rand.Text()
	expected := *healthy
	expected.Generation++
	err := l.putWithKey(ctx, "web", next, healthy, key)
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err != nil {
			// Only replay after observing the changed generation. Its old
			// precondition cannot create a new fault during cancellation.
			s, readErr := l.State(cleanup)
			if readErr != nil {
				result = errors.Join(result, fmt.Errorf("inspect web after uncertain update: %w", readErr))
				return
			}
			current := s.Find("web")
			if current == nil || current.UID != expected.UID || current.Generation != expected.Generation || current.Spec != next {
				return
			}
			if replayErr := l.putWithKey(cleanup, "web", next, healthy, key); replayErr != nil {
				result = errors.Join(result, fmt.Errorf("cannot verify ownership of broken generation: %w", replayErr))
				return
			}
		}
		if restoreErr := l.put(cleanup, "web", healthy.Spec, &expected); restoreErr != nil {
			result = errors.Join(result, fmt.Errorf("restore web after broken rollout: %w", restoreErr))
			return
		}
		result = errors.Join(result, l.Wait(cleanup))
	}()
	if err != nil {
		return err
	}
	_, result = l.observeRollout(ctx, healthy, "broken")
	return result
}

func (l *Lab) observeRollout(ctx context.Context, web *cluster.Workload, rev string) (*cluster.Workload, error) {
	deadline := time.Now().Add(90 * time.Second)
	count := 0
	for {
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("rollout of %s timed out", rev)
		}
		_, observed, err := l.echo(ctx)
		if err != nil {
			return nil, err
		}
		if observed == "broken" || (rev == "broken" && observed != web.Spec.Revision) {
			return nil, errors.New("routed an unauthorized revision")
		}
		count++
		if count%4 == 0 {
			s, err := l.State(ctx)
			if err != nil {
				return nil, err
			}
			current := s.Find("web")
			if current == nil || current.UID != web.UID || current.Generation != web.Generation+1 || current.Spec.Revision != rev {
				return nil, errors.New("concurrent spec change during rollout")
			}
			complete := settled(s) && len(s.Allocations) == 3
			if complete && ((rev == "broken" && current.Paused) || (rev != "broken" && current.Reason == "Serving" && observed == rev)) {
				l.Log("Revision %s · %s, %d successful requests, no unsafe dispatch", rev, current.Reason, count)
				return current, nil
			}
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}
