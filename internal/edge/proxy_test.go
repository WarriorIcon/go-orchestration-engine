// Verify route expiry, request admission and the idle wake boundary under contention.

package edge

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
)

type fixture struct {
	state   atomic.Pointer[cluster.State]
	updates atomic.Int32
}

func (f *fixture) Snapshot() *cluster.State { return f.state.Load() }
func (f *fixture) Update(_ context.Context, change func(*cluster.State) error) error {
	s := *f.Snapshot()
	w := *s.Workloads["u"]
	s.Workloads = map[string]*cluster.Workload{"u": &w}
	if err := change(&s); err != nil {
		return err
	}
	f.state.Store(&s)
	f.updates.Add(1)
	return nil
}

func demo(addr string) *fixture {
	now := time.Now()
	s := cluster.New(now)
	n := s.Workers["A"]
	n.Session, n.LastSeen, n.Sequence = "s", now, 1
	spec := cluster.Spec{Kind: cluster.Web, Revision: "v1", Replicas: 1, Sleep: true}
	s.Workloads["u"] = &cluster.Workload{Name: "web", UID: "u", Generation: 1, Spec: spec}
	s.Allocations["one"] = &cluster.Allocation{
		Assignment:  cluster.Assignment{ID: "one", Node: "A", UID: "u", Action: cluster.Run, Spec: spec},
		Observation: cluster.Observation{ID: "one", RuntimeID: "container", Ready: true, Address: addr},
		Selected:    true, Fresh: now,
	}
	f := new(fixture)
	f.state.Store(s)
	return f
}

func get(p *Proxy) *httptest.ResponseRecorder {
	out := httptest.NewRecorder()
	p.ServeHTTP(out, httptest.NewRequest("GET", "/", nil))
	return out
}

func TestInterleavedServicesRotateIndependently(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	f := demo(strings.TrimPrefix(server.URL, "http://"))
	s := f.Snapshot()
	s.Workloads["u"].Spec.Replicas = 2
	s.Workloads["u"].Spec.Sleep = false
	s.Workloads["v"] = &cluster.Workload{UID: "v", Name: "other", Spec: s.Workloads["u"].Spec}
	for id, uid := range map[string]string{"two": "u", "three": "v", "four": "v"} {
		a := *s.Allocations["one"]
		a.ID, a.UID, a.Observation.ID = id, uid, id
		s.Allocations[id] = &a
	}
	p := New(f)
	for range 4 {
		for _, tc := range []struct{ path, want string }{
			{"/", "one"}, {"/other", "four"}, {"/web", "two"}, {"/other", "three"},
		} {
			out := httptest.NewRecorder()
			p.ServeHTTP(out, httptest.NewRequest("GET", tc.path, nil))
			if got := out.Header().Get("X-Allocation-ID"); got != tc.want || out.Code != 200 {
				t.Fatalf("%s reached %q (%d), want %q", tc.path, got, out.Code, tc.want)
			}
		}
	}
	s.Workloads["v"].Deleted = true
	if err := p.Tick(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, ok := p.next["v"]; ok {
		t.Fatal("retained cursor for retired workload")
	}
}

func TestRouteRequiresFreshSelectionAndLoopback(t *testing.T) {
	s := demo("127.0.0.1:1234").Snapshot()
	a := s.Allocations["one"]
	if !Routable(s, a, a.Fresh) || Routable(s, a, a.Fresh.Add(cluster.ProbeTTL)) {
		t.Fatal("failed to expire a frozen snapshot at the probe deadline")
	}
	s.Workers["A"].Sequence = 0
	if Routable(s, a, a.Fresh) {
		t.Fatal("registered session routed before its first inventory")
	}
	s.Workers["A"].Sequence = 1
	for _, change := range []func(*cluster.Allocation){
		func(a *cluster.Allocation) { a.Selected = false },
		func(a *cluster.Allocation) { a.Action = cluster.Stop },
		func(a *cluster.Allocation) { a.Observation.Address = "example.com:80" },
		func(a *cluster.Allocation) { a.Observation.ID = "other" },
		func(a *cluster.Allocation) { a.Observation.Ready = false },
	} {
		copy := *a
		change(&copy)
		if Routable(s, &copy, time.Now()) {
			t.Errorf("invalid route %+v", copy)
		}
	}
}

func TestInFlightRequestPreventsIdleSleep(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
		w.WriteHeader(200)
	}))
	defer server.Close()
	f := demo(strings.TrimPrefix(server.URL, "http://"))
	p := New(f)
	p.lastDemand = time.Now().Add(-2 * idlePeriod)
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() { done <- get(p) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("request was never forwarded")
	}
	err := p.Tick(t.Context())
	close(release)
	out := <-done
	if err != nil || f.updates.Load() != 0 || out.Code != 200 || out.Header().Get("X-Allocation-ID") != "one" {
		t.Fatal("idle sleep interrupted an active request")
	}
}

func TestWakeBurstStopsAtManualScaleDown(t *testing.T) {
	f := demo("127.0.0.1:1234")
	p := New(f)
	p.lastDemand = time.Now().Add(-2 * idlePeriod)
	if err := p.Tick(t.Context()); err != nil || !f.Snapshot().Find("web").Sleeping {
		t.Fatal("did not sleep")
	}
	f.Snapshot().Allocations = nil
	var group sync.WaitGroup
	var rejected atomic.Int32
	for range 100 {
		group.Go(func() {
			out := get(p)
			if out.Code != 503 || out.Header().Get("Retry-After") == "" {
				t.Errorf("unexpected %d", out.Code)
			}
			rejected.Add(1)
		})
	}
	deadline := time.Now().Add(2 * time.Second)
	for rejected.Load() < 100-waitLimit && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if rejected.Load() != 100-waitLimit || f.updates.Load() != 2 {
		t.Errorf("burst rejected %d and generated %d transitions", rejected.Load(), f.updates.Load())
	}
	err := f.Update(t.Context(), func(s *cluster.State) error {
		w := s.Find("web")
		w.Spec.Replicas = 0
		w.Generation++
		return nil
	})
	group.Wait()
	if err != nil || rejected.Load() != 100 || f.updates.Load() != 3 {
		t.Fatal("manual stop failed to cancel the wake")
	}
}
