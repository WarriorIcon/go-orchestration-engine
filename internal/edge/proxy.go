// Package edge routes local echo traffic using the last committed cluster snapshot.
package edge

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
)

type Store interface {
	Snapshot() *cluster.State
	Update(context.Context, func(*cluster.State) error) error
}

// Proxy shares one admission lock between dispatch, request completion and
// idle sleep. It never holds that lock while waiting on SQL or an upstream.
type Proxy struct {
	store           Store
	mu              sync.Mutex
	next            map[string]uint64
	active, waiting int
	changing        bool
	lastDemand      time.Time
}

func New(store Store) *Proxy {
	return &Proxy{store: store, next: make(map[string]uint64), lastDemand: time.Now()}
}

// Fresh requires at least one inventory in this session since controller startup.
func Fresh(s *cluster.State, n *cluster.Worker, now time.Time) bool {
	return n != nil && n.Session != "" && n.Sequence > 0 && !n.LastSeen.IsZero() &&
		!n.LastSeen.Before(s.Started) && !n.LastSeen.After(now) && now.Sub(n.LastSeen) < cluster.Expiry
}

// Routable evaluates leases on the request path even if the control database
// is unavailable. Hosts are literal local addresses of published Docker ports.
func Routable(s *cluster.State, a *cluster.Allocation, now time.Time) bool {
	w := s.Workloads[a.UID]
	n := s.Workers[a.Node]
	if w == nil || w.Deleted || w.Sleeping || w.Spec.Replicas == 0 || !a.Routable(now) || a.Fresh.Before(s.Started) {
		return false
	}
	if !Fresh(s, n, now) {
		return false
	}
	o := a.Observation
	addr, err := netip.ParseAddrPort(o.Address)
	return o.ID == a.ID && o.RuntimeID != "" && o.Error == "" && !o.Stopped &&
		err == nil && addr.Addr().IsLoopback() && addr.Port() != 0
}

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// The demo supports read-only echo requests. Never queue or retry a write.
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "only GET is supported", http.StatusMethodNotAllowed)
		return
	}
	name := strings.TrimPrefix(r.URL.Path, "/")
	if name == "" {
		name = "web"
	}
	s, a := p.admit(r.Context(), name)
	if a == nil {
		w.Header().Set("Retry-After", "1")
		http.Error(w, "no ready target", http.StatusServiceUnavailable)
		return
	}
	if name == "web" {
		defer p.complete()
	}
	version := s.Workers[a.Node].Version
	w.Header().Set("X-Allocation-ID", a.ID)
	w.Header().Set("X-Revision", a.Spec.Revision)
	w.Header().Set("X-Worker-ID", a.Node)
	w.Header().Set("X-Plan-Version", strconv.FormatInt(version, 10))
	w.Header().Set("Cache-Control", "no-store")
	slog.DebugContext(r.Context(), "dispatch", "allocation", a.ID, "node", a.Node, "plan", version)
	proxy := httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.URL.Scheme = "http"
			pr.Out.URL.Host = a.Observation.Address
			pr.Out.URL.Path = "/"
			pr.Out.URL.RawPath = ""
			pr.Out.Host = pr.Out.URL.Host
			pr.Out.Header = make(http.Header)
		},
		Transport: transport,
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
			http.Error(w, "selected target unavailable", http.StatusBadGateway)
		},
	}
	ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
	defer cancel()
	proxy.ServeHTTP(w, r.WithContext(ctx))
}

// Avoid reusing a pooled connection after Docker recycles a published port.
var transport = &http.Transport{DisableKeepAlives: true, ResponseHeaderTimeout: 4 * time.Second}

func (p *Proxy) choose(s *cluster.State, w *cluster.Workload, now time.Time) *cluster.Allocation {
	var ids []string
	for id, a := range s.Allocations {
		if a.UID == w.UID && Routable(s, a, now) {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	slices.Sort(ids)
	// Interleaved requests to a different service must not consume our turn.
	id := ids[p.next[w.UID]%uint64(len(ids))]
	p.next[w.UID]++
	return s.Allocations[id]
}

func (p *Proxy) complete() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.active--
	p.lastDemand = time.Now()
}
