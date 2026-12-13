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
	for slot := range w.WebSlots {
		if slot > w.Spec.Replicas {
			delete(w.WebSlots, slot)
		}
	}
	// A draining copy and an outstanding stop on a reachable agent still
	// occupy the surge slot. Unreachable stops retain their full reservations
	// in placement, but must not indefinitely freeze updates on other hosts.
	retiring := make(map[int]bool)
	haveStop := false
	for _, a := range allocations {
		switch {
		case a.Action == cluster.Stop:
		case a.Slot > w.Spec.Replicas:
			r.stop(a, "ScaledDown")
		case !a.Draining.IsZero():
			if r.elapsed(a.Draining) >= drainTime {
				r.stop(a, "Drained")
			}
		case !a.Selected && (!matches(a, w) || w.Paused):
			r.stop(a, "CandidateSuperseded")
		case a.Observation.Error == "start_failed":
			if a.Selected && r.proven(a) {
				r.recoveryFailed(a, "ProcessExited")
			} else {
				r.failure(a)
			}
		case a.Selected:
			if r.ready(a) {
				r.remember(a)
			} else if r.startTimedOut(a) {
				if r.proven(a) {
					r.recoveryFailed(a, "ReadinessTimeout")
				} else {
					w.Paused = true
					r.stop(a, "ReadinessTimeout")
				}
				break
			}
			selected[a.Slot] = a
			continue
		default:
			candidate = a
			continue
		}
		haveStop = true
		if a.Action != cluster.Stop || !r.expired(a.Node) {
			retiring[a.Slot] = true
		}
	}
	var rolling string
	if candidate != nil {
		rolling = r.rollout(selected[candidate.Slot], candidate)
		if candidate.Selected {
			selected[candidate.Slot] = candidate
			r.remember(candidate)
		}
	}
	// A wake cannot bypass an unfinished sleep stop, even on a lost agent.
	if w.Spec.Sleep && haveStop && len(selected) == 0 {
		return "Retiring"
	}
	// Rolling out a new revision and restoring lost capacity are independent.
	// Preserve the slot's previous revision, including its original budget.
	// A paused candidate must never become a replacement by accident.
	if why := r.restore(selected, retiring); why != "" {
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
	var update int
	starting := false
	for slot := 1; slot <= w.Spec.Replicas; slot++ {
		a := selected[slot]
		if a == nil {
			if retiring[slot] {
				return "Retiring"
			}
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
		if len(retiring) != 0 {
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

func (r reconciler) remember(a *cluster.Allocation) {
	if r.w.WebSlots == nil {
		r.w.WebSlots = make(map[int]cluster.WebSlot)
	}
	r.w.WebSlots[a.Slot] = cluster.WebSlot{Allocation: a.ID, Spec: a.Spec, Generation: a.Generation}
}

func (r reconciler) proven(a *cluster.Allocation) bool {
	slot, ok := r.w.WebSlots[a.Slot]
	return ok && slot.Spec == a.Spec && slot.Generation == a.Generation
}

// A transient unhealthy probe on a previously serving runtime is not a failed boot.
func (r reconciler) startTimedOut(a *cluster.Allocation) bool {
	return r.w.WebSlots[a.Slot].Allocation != a.ID && r.fresh(a.Node) &&
		a.Observation.Error == "" && r.elapsed(a.Created) >= startTimeout
}

func (r reconciler) recoveryFailed(a *cluster.Allocation, reason string) {
	r.stop(a, reason)
	slot := r.w.WebSlots[a.Slot]
	slot.Failures++
	if slot.Failures < 5 {
		slot.RetryAfter = r.now.Add(retryDelay(a.ID, slot.Failures))
	}
	r.w.WebSlots[a.Slot] = slot
}

func (r reconciler) restore(selected map[int]*cluster.Allocation, retiring map[int]bool) string {
	var pending string
	for slot := 1; slot <= r.w.Spec.Replicas; slot++ {
		old := selected[slot]
		if old == nil {
			last, ok := r.w.WebSlots[slot]
			// A full PUT clears the retry budget. With no live target to
			// protect, the new desired spec can then use this slot directly.
			if !ok || (!r.w.Paused && last.Failures == 0) {
				continue
			}
			switch {
			case retiring[slot]:
				pending = "Retiring"
			case last.Failures >= 5:
				pending = "RecoveryPaused"
			case r.now.Before(last.RetryAfter):
				pending = "RecoveryBackoff"
			default:
				next, why := r.reserveRevision(slot, true, "", last.Spec, last.Generation)
				if next == nil {
					pending = why
				} else {
					selected[slot] = next
				}
			}
			continue
		}
		if !r.expired(old.Node) {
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
