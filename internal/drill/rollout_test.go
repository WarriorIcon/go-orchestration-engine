// Interrupt the deliberately broken rollout and verify the exact generation restored by cleanup.

package drill

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
	"github.com/WarriorIcon/go-orchestration-engine/internal/httpapi"
)

type rolloutStore struct{ s *cluster.State }

func (f rolloutStore) Snapshot() *cluster.State { return f.s }
func (f rolloutStore) Update(_ context.Context, change func(*cluster.State) error) error {
	return change(f.s)
}

type exchange func(*http.Request) (*http.Response, error)

func (e exchange) RoundTrip(r *http.Request) (*http.Response, error) { return e(r) }

func TestInterruptedRolloutRestoresOnlyItsOwnChange(t *testing.T) {
	for _, scenario := range []string{"canceled watch", "lost receipt", "concurrent edit"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			now := time.Now()
			s := cluster.New(now)
			for _, n := range s.Workers {
				n.LastSeen, n.Sequence = now, 1
			}
			healthy := cluster.Workload{Name: "web", UID: "u", Generation: 4, Spec: cluster.Spec{Kind: cluster.Web, Revision: "v2", Replicas: 2, CPU: 500, Memory: 512}}
			web := healthy
			s.Workloads["u"] = &web
			for _, id := range []string{"one", "two", "writer"} {
				s.Allocations[id] = &cluster.Allocation{
					Assignment:  cluster.Assignment{ID: id, Node: "A", UID: "u", Spec: web.Spec, Action: cluster.Run},
					Observation: cluster.Observation{ID: id, Ready: true, RuntimeID: id, Address: "127.0.0.1:1234"},
					Selected:    true, Fresh: now,
				}
			}
			s.Allocations["writer"].UID = "db"
			s.Allocations["writer"].Spec.Kind = cluster.Writer
			s.Volumes["V1"].UID, s.Volumes["V1"].Owner = "db", "writer"
			h := httpapi.New(rolloutStore{s}, "test")
			lost := false
			client := &http.Client{Transport: exchange(func(r *http.Request) (*http.Response, error) {
				if err := r.Context().Err(); err != nil {
					return nil, err
				}
				if r.URL.Host == "echo" {
					cancel()
					if scenario == "concurrent edit" {
						web.Generation++
						web.Spec.Revision = "v1"
					}
					return nil, context.Canceled
				}
				out := httptest.NewRecorder()
				h.ServeHTTP(out, r)
				if scenario == "lost receipt" && !lost && r.Method == "PUT" {
					lost = true
					cancel()
					return nil, context.Canceled
				}
				return out.Result(), nil
			})}
			lab := Lab{api: "http://control", proxy: "http://echo", token: "test", http: client}
			err := lab.rejectBroken(ctx, &healthy)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("lost initial cancellation: %v", err)
			}
			want := healthy.Spec.Revision
			if scenario == "concurrent edit" {
				want = "v1"
			}
			if web.Generation != 6 || web.Spec.Revision != want {
				t.Fatalf("unexpected final state %+v, error %v", web, err)
			}
		})
	}
}
