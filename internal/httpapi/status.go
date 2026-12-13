// Render one immutable snapshot as operator JSON or a cluster overview.

package httpapi

import (
	"bytes"
	_ "embed"
	"html/template"
	"maps"
	"net/http"
	"slices"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
	"github.com/WarriorIcon/go-orchestration-engine/internal/edge"
)

//go:embed dashboard.html
var page string

var overview = template.Must(template.New("overview").Parse(page))

func publicState(s *cluster.State) any {
	type node struct {
		ID                             string
		CPU, Memory                    int
		Drain                          bool
		LastSeen                       time.Time
		Sequence, Version, LastApplied int64
	}
	nodes := make(map[string]node, len(s.Workers))
	for id, w := range s.Workers {
		nodes[id] = node{id, w.CPU, w.Memory, w.Drain, w.LastSeen, w.Sequence, w.Version, w.LastApplied}
	}
	return struct {
		Started     time.Time
		Workloads   map[string]*cluster.Workload
		Workers     map[string]node
		Allocations map[string]*cluster.Allocation
		Volumes     map[string]*cluster.Volume
		Events      []cluster.Event
	}{s.Started, s.Workloads, nodes, s.Allocations, s.Volumes, s.Events}
}

func recent(s *cluster.State, uid string, limit int) []cluster.Event {
	out := make([]cluster.Event, 0, limit)
	for i := len(s.Events) - 1; i >= 0 && len(out) < limit; i-- {
		if uid == "" || uid == s.Events[i].UID {
			out = append(out, s.Events[i])
		}
	}
	return out
}

type assignment struct {
	ID, Node, Revision, Action string
	Ready, Routed              bool
	ReportAgeSeconds           *int64
}

type status struct {
	UID, Name, Reason, Tag string
	Availability           string
	Generation, Observed   int64
	Spec                   cluster.Spec
	Paused, Sleeping       bool
	Ready, Serving         int
	Assignments            []assignment
}

// Reason describes the last reconciliation. Availability also accounts for
// expiring evidence when the store is offline and that decision cannot change.
func availability(v status) string {
	if v.Spec.Replicas == 0 || v.Sleeping {
		if len(v.Assignments) > 0 {
			return "Retiring"
		}
		if v.Sleeping {
			return "Sleeping"
		}
		return "Stopped"
	}
	count := v.Ready
	if v.Spec.Kind == cluster.Web {
		count = v.Serving
	}
	switch {
	case count == 0 && v.Spec.Kind == cluster.Writer && len(v.Assignments) > 0:
		// An unreachable writer can still accept SQL. Unlike a missing HTTP
		// route, a lack of evidence cannot prove the service is unavailable.
		return "Unknown"
	case count == 0:
		return "Unavailable"
	case count < v.Spec.Replicas:
		return "Degraded"
	default:
		return "Available"
	}
}

func age(last, now time.Time) *int64 {
	if last.IsZero() || last.After(now) {
		return nil
	}
	seconds := int64(now.Sub(last) / time.Second)
	return &seconds
}

func describe(s *cluster.State, a *cluster.Allocation, now time.Time) assignment {
	v := assignment{ID: a.ID, Node: a.Node, Revision: a.Spec.Revision, Action: a.Action}
	worker := s.Workers[a.Node]
	if worker != nil && worker.Sequence > 0 {
		v.ReportAgeSeconds = age(worker.LastSeen, now)
	}
	v.Ready = edge.Fresh(s, worker, now) && a.Action == cluster.Run && a.Observation.Ready &&
		!a.Fresh.IsZero() && !a.Fresh.Before(s.Started) && !now.Before(a.Fresh) && now.Sub(a.Fresh) < cluster.ProbeTTL
	v.Routed = edge.Routable(s, a, now)
	return v
}

func statusOf(s *cluster.State, w *cluster.Workload, now time.Time) status {
	v := status{
		UID: w.UID, Name: w.Name, Reason: w.Reason, Tag: tag(w.UID, w.Generation),
		Spec: w.Spec, Generation: w.Generation, Observed: w.Observed,
		Paused: w.Paused, Sleeping: w.Sleeping, Assignments: []assignment{},
	}
	for _, id := range slices.Sorted(maps.Keys(s.Allocations)) {
		a := s.Allocations[id]
		if a.UID != w.UID {
			continue
		}
		item := describe(s, a, now)
		v.Assignments = append(v.Assignments, item)
		if item.Ready {
			v.Ready++
		}
		if item.Routed {
			v.Serving++
		}
	}
	v.Availability = availability(v)
	return v
}

func dashboard(w http.ResponseWriter, s *cluster.State, now time.Time) {
	type node struct {
		ID                               string
		CPU, Memory, UsedCPU, UsedMemory int
		Fresh, Drain                     bool
		Age                              *int64
	}
	view := struct {
		Time        string
		Workers     map[string]*node
		Workloads   map[string]status
		Assignments []assignment
		Volumes     map[string]*cluster.Volume
		Events      []cluster.Event
	}{
		Time: now.UTC().Format("15:04:05"), Workers: make(map[string]*node),
		Workloads: make(map[string]status), Volumes: s.Volumes, Events: recent(s, "", 12),
	}
	for id, n := range s.Workers {
		t := age(n.LastSeen, now)
		if n.Sequence <= 0 {
			t = nil
		}
		view.Workers[id] = &node{ID: id, CPU: n.CPU, Memory: n.Memory, Drain: n.Drain, Age: t, Fresh: edge.Fresh(s, n, now)}
	}
	for _, work := range s.Workloads {
		if !work.Deleted {
			view.Workloads[work.Name] = statusOf(s, work, now)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(s.Allocations)) {
		a := s.Allocations[id]
		view.Assignments = append(view.Assignments, describe(s, a, now))
		if n := view.Workers[a.Node]; n != nil {
			cpu, memory := a.Reserved()
			n.UsedCPU += cpu
			n.UsedMemory += memory
		}
	}
	var html bytes.Buffer
	if err := overview.Execute(&html, view); err != nil {
		problem(w, 500, "dashboard render failed")
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'")
	_, _ = html.WriteTo(w)
}
