// Package controller reconciles desired workloads with reported runtime state at an explicit instant.
package controller

import (
	"hash/fnv"
	"maps"
	"slices"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
)

const (
	drainTime    = 10 * time.Second
	startTimeout = 30 * time.Second
)

// Reconcile mutates the caller's private transaction snapshot. Worker plans
// become visible together at commit. No runtime operation happens here.
func Reconcile(s *cluster.State, now time.Time) {
	grouped := make(map[string][]*cluster.Allocation)
	for _, id := range slices.Sorted(maps.Keys(s.Allocations)) {
		a := s.Allocations[id]
		grouped[a.UID] = append(grouped[a.UID], a)
	}
	uids := slices.Sorted(maps.Keys(s.Workloads))
	// Place pinned work first so a flexible request cannot take its only home.
	for _, kind := range []string{cluster.Writer, cluster.Web} {
		for _, uid := range uids {
			w := s.Workloads[uid]
			if w.Spec.Kind != kind {
				continue
			}
			r := reconciler{s: s, w: w, now: now}
			reason := r.workload(grouped[uid])
			if reason != w.Reason || w.Generation != w.Observed {
				s.Record(now, uid, "status", reason, "")
			}
			w.Observed, w.Reason = w.Generation, reason
		}
	}
}

type reconciler struct {
	s   *cluster.State
	w   *cluster.Workload
	now time.Time
}

func (r reconciler) workload(allocations []*cluster.Allocation) string {
	w := r.w
	if w.Deleted || w.Sleeping || w.Spec.Replicas == 0 {
		if w.Deleted || w.Spec.Replicas == 0 {
			w.WebSlots = nil
		}
		for _, a := range allocations {
			r.stop(a, "NoLongerDesired")
		}
		if len(allocations) > 0 {
			return "Retiring"
		}
		if w.Sleeping && !w.Deleted && w.Spec.Replicas > 0 {
			return "Sleeping"
		}
		return "Stopped"
	}
	if w.Spec.Kind == cluster.Writer {
		return r.writer(allocations)
	}
	return r.web(allocations)
}

func (r reconciler) writer(allocations []*cluster.Allocation) string {
	w := r.w
	v := r.s.Volumes[w.Spec.Volume]
	if v == nil || v.UID != w.UID || v.Home == "" || w.Spec.Replicas != 1 {
		return "Blocked:VolumeBinding"
	}
	if v.Owner == "" {
		if len(allocations) > 0 {
			return "Blocked:UnknownOwner"
		}
		if w.Paused {
			return "Paused"
		}
		if r.now.Before(w.RetryAfter) {
			return "Backoff"
		}
		a, why := r.reserve(1, true, v.Home)
		if a == nil {
			return "Pending:" + why
		}
		v.Owner = a.ID
		// A crash after issuing this one-time grant must never authorize
		// a different attempt to initialize a blank replacement volume.
		a.Initialize = !v.Initialized
		v.Initialized = true
		return "Starting"
	}
	a := r.s.Allocations[v.Owner]
	if len(allocations) != 1 || a == nil || a.UID != w.UID || a.Node != v.Home || a.Spec.Volume != v.ID {
		return "Blocked:UnknownOwner"
	}
	if a.Action == cluster.Stop {
		return "Retiring"
	}
	if !r.fresh(a.Node) {
		return "Blocked:WriterUnreachable"
	}
	if a.Observation.Error == "start_failed" {
		r.failure(a)
		return "Retiring"
	}
	if a.Observation.Error != "" {
		return "Blocked:WriterIdentity"
	}
	if r.s.Workers[a.Node].Drain {
		return "Blocked:VolumePinned"
	}
	if !matches(a, w) {
		if !r.holdResize(a) {
			return "Pending:ResizeCapacity"
		}
		r.stop(a, "WriterSpecChanged")
		return "Retiring"
	}
	if r.ready(a) {
		return "Ready"
	}
	return "Starting"
}

func (r reconciler) stop(a *cluster.Allocation, reason string) {
	if a.Action == cluster.Stop {
		return
	}
	node := r.s.Workers[a.Node]
	node.Version++
	a.Action, a.StopVersion, a.Selected = cluster.Stop, node.Version, false
	r.s.Record(r.now, a.UID, "stop", reason, a.ID)
}

func (r reconciler) failure(a *cluster.Allocation) {
	r.stop(a, "StartFailed")
	w := r.w
	w.Failures++
	if w.Failures >= 5 {
		w.Paused = true
		return
	}
	w.RetryAfter = r.now.Add(retryDelay(a.ID, w.Failures))
}

// Stable jitter keeps retries separated and a simulated trace replayable.
func retryDelay(id string, failures int) time.Duration {
	h := fnv.New32a()
	h.Write([]byte(id))
	return (time.Second << (failures - 1)) + time.Duration(h.Sum32()%1000)*time.Millisecond
}

func (r reconciler) fresh(node string) bool {
	w := r.s.Workers[node]
	return w != nil && w.Session != "" && w.Sequence > 0 && !w.LastSeen.IsZero() && !w.LastSeen.Before(r.s.Started) &&
		!r.now.Before(w.LastSeen) && r.now.Sub(w.LastSeen) < cluster.Expiry
}

// A new session immediately loses scheduling eligibility. Replacing the old
// attempt still needs the full expiry window since the last actual report.
func (r reconciler) expired(node string) bool {
	w := r.s.Workers[node]
	return w != nil && r.elapsed(w.LastSeen) >= cluster.Expiry
}

func (r reconciler) ready(a *cluster.Allocation) bool {
	return r.fresh(a.Node) && a.Observation.Ready && !a.Fresh.IsZero() && !a.Fresh.Before(r.s.Started) &&
		!r.now.Before(a.Fresh) && r.now.Sub(a.Fresh) < cluster.ProbeTTL
}

func matches(a *cluster.Allocation, w *cluster.Workload) bool {
	return a.Spec.Revision == w.Spec.Revision && a.Spec.CPU == w.Spec.CPU && a.Spec.Memory == w.Spec.Memory
}
