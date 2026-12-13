// Observe continuous HTTP traffic during a healthy upgrade and a failed candidate.

package drill

import (
	"context"
	"errors"
	"fmt"
	"time"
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
	for _, rev := range []string{spec.Revision, "broken"} {
		next := spec
		next.Revision = rev
		if err := l.put(ctx, "web", next, web); err != nil {
			return err
		}
		deadline := time.Now().Add(90 * time.Second)
		count := 0
		for {
			if time.Now().After(deadline) {
				return fmt.Errorf("rollout of %s timed out", rev)
			}
			_, observed, err := l.echo(ctx)
			if err != nil {
				return err
			}
			if observed == "broken" || (rev == "broken" && observed != spec.Revision) {
				return errors.New("routed an unauthorized revision")
			}
			count++
			if count%4 == 0 {
				s, err = l.State(ctx)
				if err != nil {
					return err
				}
				current := s.Find("web")
				if current == nil || current.UID != web.UID || current.Generation != web.Generation+1 {
					return errors.New("concurrent spec change during rollout")
				}
				complete := settled(s) && len(s.Allocations) == 3
				if complete && ((rev == "broken" && current.Paused) || (rev != "broken" && current.Reason == "Serving" && observed == rev)) {
					web = current
					l.Log("Revision %s · %s, %d successful requests, no unsafe dispatch", rev, current.Reason, count)
					break
				}
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	if err := l.put(ctx, "web", spec, web); err != nil {
		return err
	}
	return l.Wait(ctx)
}
