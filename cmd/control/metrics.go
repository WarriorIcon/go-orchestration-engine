// Export bounded controller and proxy signals without service or allocation labels.

package main

import (
	"crypto/subtle"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/edge"
)

type counters struct {
	transitions, failures, micros, requests, serverErrors atomic.Uint64
}

func (c *counters) record(d time.Duration, err error) {
	c.transitions.Add(1)
	c.micros.Add(uint64(d.Microseconds()))
	if err != nil {
		c.failures.Add(1)
	}
}

type observed struct {
	http.ResponseWriter
	code int
}

func (w *observed) WriteHeader(code int)        { w.code = code; w.ResponseWriter.WriteHeader(code) }
func (w *observed) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (c *counters) observeHTTP(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		out := &observed{ResponseWriter: w}
		h.ServeHTTP(out, r)
		c.requests.Add(1)
		if out.code >= 500 {
			c.serverErrors.Add(1)
		}
	})
}

func (c *counters) handler(s *service, token string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if subtle.ConstantTimeCompare([]byte("Bearer "+token), []byte(r.Header.Get("Authorization"))) != 1 {
			w.WriteHeader(401)
			return
		}
		now, st := time.Now(), s.Snapshot()
		fresh, routed, blocked := 0, 0, 0
		for _, v := range st.Workers {
			if edge.Fresh(st, v, now) {
				fresh++
			}
		}
		for _, v := range st.Allocations {
			if edge.Routable(st, v, now) {
				routed++
			}
		}
		for _, v := range st.Workloads {
			if strings.HasPrefix(v.Reason, "Blocked") {
				blocked++
			}
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		fmt.Fprintf(w, "orch_transitions_total %d\norch_rejected_transitions_total %d\norch_transition_seconds_total %f\n", c.transitions.Load(), c.failures.Load(), float64(c.micros.Load())/1e6)
		fmt.Fprintf(w, "orch_proxy_requests_total %d\norch_proxy_errors_total %d\norch_fresh_workers %d\norch_routed_replicas %d\norch_blocked_workloads %d\n", c.requests.Load(), c.serverErrors.Load(), fresh, routed, blocked)
	})
}
