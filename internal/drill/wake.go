// Observe a live idle transition and account for a bounded simultaneous burst.

package drill

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
)

func (l *Lab) Wake(ctx context.Context) (result error) {
	if err := l.Wait(ctx); err != nil {
		return err
	}
	s, err := l.State(ctx)
	if err != nil {
		return err
	}
	old := s.Find("web")
	if old == nil || old.Spec.Replicas != 2 || old.Paused {
		return errors.New("wake requires two healthy web replicas")
	}
	spec := old.Spec
	spec.Replicas = 1
	spec.Sleep = true
	if err = l.put(ctx, "web", spec, old); err != nil {
		return err
	}
	// Do not overwrite a concurrent edit when restoring the original replica goal.
	expected := *old
	expected.Generation++
	defer func() {
		restore, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		err := l.put(restore, "web", old.Spec, &expected)
		if err == nil {
			err = l.Wait(restore)
		}
		result = errors.Join(result, err)
	}()
	l.Log("Waiting for one minute of inactivity. Keep the web endpoint idle.")
	var before int64
	_, err = l.waitFor(ctx, 90*time.Second, "sleep and stop acknowledgment", func(st *cluster.State) bool {
		w := st.Find("web")
		if w == nil || !w.Sleeping || w.Reason != "Sleeping" {
			return false
		}
		before = w.NextAttempt
		return true
	})
	if err != nil {
		return err
	}
	start := time.Now()
	gate := make(chan struct{})
	results := make(chan string, 100)
	var wg sync.WaitGroup
	client := &http.Client{Timeout: 8 * time.Second}
	for range cap(results) {
		wg.Go(func() {
			<-gate
			req, e := http.NewRequestWithContext(ctx, http.MethodGet, l.proxy+"/", nil)
			if e != nil {
				results <- "invalid"
				return
			}
			resp, e := client.Do(req)
			if e != nil {
				results <- "invalid"
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode == 503 && resp.Header.Get("Retry-After") != "" {
				results <- "retry"
				return
			}
			var v struct{ Allocation string }
			if resp.StatusCode != 200 || json.NewDecoder(resp.Body).Decode(&v) != nil || v.Allocation == "" || resp.Header.Get("X-Allocation-ID") != v.Allocation {
				results <- "invalid"
				return
			}
			results <- v.Allocation
		})
	}
	close(gate)
	wg.Wait()
	close(results)
	s, err = l.wait(ctx, "one wake", func(st *cluster.State) bool { return len(routes(st)) == 1 })
	if err != nil {
		return err
	}
	if s.Find("web").NextAttempt != before+1 {
		return errors.New("wake did not produce exactly one new attempt")
	}
	allowed := routes(s)
	retry := 0
	for id := range results {
		if id == "retry" {
			retry++
			continue
		}
		if _, ok := allowed[id]; !ok {
			return fmt.Errorf("invalid wake outcome %s", id)
		}
	}
	id, _, err := l.echo(ctx)
	if err != nil || allowed[id] == "" {
		return errors.New("wake never served the new target")
	}
	l.Log("Wake · one start, %d HTTP 200, %d HTTP 503 with Retry-After, verified serving after %s", 100-retry, retry, time.Since(start).Round(time.Millisecond))
	return nil
}
