// HTTP replicas permit overlap, but each slot has only one selected target.

package controller

import (
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
)

func (r reconciler) web(allocations []*cluster.Allocation) string {
	w := r.w
	selected := make(map[int]*cluster.Allocation)
	var candidate *cluster.Allocation
	retiring := false
	for _, a := range allocations {
		switch {
		case a.Action == cluster.Stop:
			retiring = true
		case a.Slot > w.Spec.Replicas:
			r.stop(a, "ScaledDown")
			retiring = true
		case !a.Draining.IsZero():
			if r.elapsed(a.Draining) >= drainTime {
				r.stop(a, "Drained")
			}
			retiring = true
		case !a.Selected && (!matches(a, w) || w.Paused):
			r.stop(a, "CandidateSuperseded")
			retiring = true
		case a.Observation.Error == "start_failed":
			r.failure(a)
			retiring = true
		case a.Selected:
			selected[a.Slot] = a
		default:
			candidate = a
		}
	}
	var rolling string
	if candidate != nil {
		rolling = r.rollout(selected[candidate.Slot], candidate)
		if candidate.Selected {
			selected[candidate.Slot] = candidate
		}
	}
	// Rolling out a new revision and restoring lost capacity are independent.
	// Preserve the slot's previous revision, including its original budget.
	// A paused candidate must never become a replacement by accident.
	if why := r.restore(selected); why != "" {
		return "Pending:" + why
	}
	if rolling != "" {
		return rolling
	}
	if w.Paused {
		return "Paused"
	}
	if r.now.Before(w.RetryAfter) {
		return "Backoff"
	}
	// Waking the service cannot resurrect the retiring attempt.
	if w.Spec.Sleep && retiring && len(selected) == 0 {
		return "Retiring"
	}

	var update int
	starting := false
	for slot := 1; slot <= w.Spec.Replicas; slot++ {
		a := selected[slot]
		if a == nil {
			if _, why := r.reserve(slot, true, ""); why != "" {
				return "Pending:" + why
			}
			starting = true
			continue
		}
		if !r.ready(a) {
			starting = true
		}
		if update == 0 && (!matches(a, w) || r.s.Workers[a.Node].Drain) {
			update = slot
		}
	}
	if update != 0 {
		if retiring {
			return "Retiring"
		}
		if _, why := r.reserve(update, false, ""); why != "" {
			return "Pending:" + why
		}
		return "Rolling"
	}
	if starting {
		return "Starting"
	}
	return "Serving"
}

func (r reconciler) restore(selected map[int]*cluster.Allocation) string {
	var pending string
	for slot := 1; slot <= r.w.Spec.Replicas; slot++ {
		old := selected[slot]
		if old == nil || !r.expired(old.Node) {
			continue
		}
		if matches(old, r.w) && (r.w.Paused || r.now.Before(r.w.RetryAfter)) {
			pending = "RevisionUnavailable"
			continue
		}
		next, why := r.reserveRevision(slot, true, "", old.Spec, old.Generation)
		if next == nil {
			pending = why
			continue
		}
		r.stop(old, "WorkerExpired")
		selected[slot] = next
	}
	return pending
}

func (r reconciler) rollout(old, candidate *cluster.Allocation) string {
	if r.ready(candidate) && !r.s.Workers[candidate.Node].Drain && !r.w.Paused {
		if old != nil {
			old.Selected = false
			old.Draining = r.now
		}
		candidate.Selected = true
		r.s.Record(r.now, r.w.UID, "promote", "CandidateReady", candidate.ID)
		return "Retiring"
	}
	if r.elapsed(candidate.Created) >= startTimeout {
		r.w.Paused = true
		r.stop(candidate, "ReadinessTimeout")
		return "Paused"
	}
	return "Rolling"
}

// Give the proxy and workers a fresh window after a controller restart.
func (r reconciler) elapsed(since time.Time) time.Duration {
	if since.Before(r.s.Started) {
		since = r.s.Started
	}
	return r.now.Sub(since)
}
