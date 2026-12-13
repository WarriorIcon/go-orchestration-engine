// Exercise web recovery across process loss, stalled startup and unreachable reservations.

package controller

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
)

func TestPausedRolloutRestoresExitedProcess(t *testing.T) {
	s, now := fixture(t, false)
	w, old := s.Workloads["web"], s.Allocations["web-1-1"]
	syncNode(t, s, "A", now, ready(old.ID, 1))
	w.Generation++
	w.Spec.Revision = "broken"
	w.Spec.CPU = 1000
	Reconcile(s, now)
	bad := s.Allocations["web-1-2"]
	now = now.Add(startTimeout)
	syncNode(t, s, "A", now, ready(old.ID, 2))
	Reconcile(s, now)
	syncNode(t, s, "A", now, ready(old.ID, 3), stopped(bad))
	Reconcile(s, now)
	if !w.Paused || !old.Routable(now) {
		t.Fatal("expected paused rollout with a working predecessor")
	}

	syncNode(t, s, "A", now, cluster.Observation{ID: old.ID, RuntimeID: old.Observation.RuntimeID, Probe: 4, Error: "start_failed"})
	Reconcile(s, now)
	syncNode(t, s, "A", now, stopped(old))
	Reconcile(s, now)
	if !w.Paused || w.Failures != 0 || w.NextAttempt != 2 || w.Reason != "Pending:RecoveryBackoff" {
		t.Fatalf("wrong retry budget: %+v", w)
	}
	// Reload the same JSON state used by the store after the old allocation disappears.
	b, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	s = new(cluster.State)
	if err = json.Unmarshal(b, s); err != nil {
		t.Fatal(err)
	}
	w = s.Workloads["web"]
	now = w.WebSlots[1].RetryAfter
	Reconcile(s, now)
	replacement := s.Allocations["web-1-3"]
	if replacement == nil || !replacement.Selected || replacement.Spec != old.Spec || replacement.Generation != old.Generation {
		t.Fatalf("lost serving spec or started the paused revision: %+v", replacement)
	}
	syncNode(t, s, replacement.Node, now, ready(replacement.ID, 1))
	Reconcile(s, now)
	if !replacement.Routable(now) || !w.Paused || w.NextAttempt != 3 || w.WebSlots[1].Failures != 0 {
		t.Fatalf("recovery changed the rollout or failed to reset its retry budget: %+v", w)
	}
}

func TestSelectedRecoveryHasBoundedBackoff(t *testing.T) {
	s, now := fixture(t, false)
	w := s.Workloads["web"]
	syncNode(t, s, "A", now, ready("web-1-1", 1))
	Reconcile(s, now)
	for n := 1; n <= 5; n++ {
		d := Plan(s, "A").Assignments[0]
		a := s.Allocations[d.ID]
		syncNode(t, s, "A", now, cluster.Observation{ID: a.ID, RuntimeID: a.Observation.RuntimeID, Error: "start_failed"})
		Reconcile(s, now)
		syncNode(t, s, "A", now, stopped(a))
		Reconcile(s, now)
		if len(s.Allocations) != 0 || w.WebSlots[1].Failures != n {
			t.Fatalf("attempt %d bypassed recovery limit", n)
		}
		if n < 5 {
			now = w.WebSlots[1].RetryAfter
			Reconcile(s, now.Add(-time.Nanosecond))
			if len(s.Allocations) != 0 {
				t.Fatal("retried before deadline")
			}
			syncNode(t, s, "A", now)
			Reconcile(s, now)
		}
	}
	now = now.Add(time.Minute)
	syncNode(t, s, "A", now)
	Reconcile(s, now)
	if w.Reason != "Pending:RecoveryPaused" || w.NextAttempt != 5 || len(s.Allocations) != 0 {
		t.Fatalf("unbounded recovery: %+v", w)
	}
}

func TestLostReservationCannotFreezeHealthyRollout(t *testing.T) {
	s, now := fixture(t, false)
	w, old := s.Workloads["web"], s.Allocations["web-1-1"]
	syncNode(t, s, "A", now, ready(old.ID, 1))
	Reconcile(s, now)
	now = now.Add(cluster.Expiry)
	syncNode(t, s, "B", now)
	Reconcile(s, now)
	next := s.Allocations["web-1-2"]
	syncNode(t, s, "B", now, ready(next.ID, 1))
	w.Spec.Revision = "v2"
	w.Generation++
	for range 20 {
		Reconcile(s, now)
	}
	candidate := s.Allocations["web-1-3"]
	if candidate == nil || candidate.Selected || candidate.Spec.Revision != "v2" || w.NextAttempt != 3 {
		t.Fatalf("expected a single surge on B: %+v", w)
	}
	syncNode(t, s, "B", now, ready(next.ID, 2), ready(candidate.ID, 1))
	Reconcile(s, now)
	if !candidate.Routable(now) || next.Routable(now) || s.Allocations[old.ID] != old || old.Action != cluster.Stop {
		t.Fatal("cutover released a lost reservation or kept an obsolete route")
	}
	w.Generation++
	w.Spec.Revision = "v1"
	Reconcile(s, now)
	if w.NextAttempt != 3 {
		t.Fatal("started another candidate during a live drain")
	}
	now = now.Add(drainTime)
	syncNode(t, s, "B", now, ready(candidate.ID, 2))
	Reconcile(s, now)
	if w.NextAttempt != 3 || next.Action != cluster.Stop {
		t.Fatal("bypassed a live stop")
	}
	syncNode(t, s, "B", now, ready(candidate.ID, 3), stopped(next))
	Reconcile(s, now)
	if w.NextAttempt != 4 || s.Allocations[old.ID] != old {
		t.Fatal("held stop incorrectly affected the next rollout")
	}
}

func TestColdStartTimeoutOnlyBeforeFirstReadiness(t *testing.T) {
	for _, served := range []bool{false, true} {
		s, now := fixture(t, false)
		w, a := s.Workloads["web"], s.Allocations["web-1-1"]
		if served {
			syncNode(t, s, "A", now, ready(a.ID, 1))
			Reconcile(s, now)
		}
		now = now.Add(startTimeout)
		syncNode(t, s, "A", now, cluster.Observation{ID: a.ID, RuntimeID: "runtime-" + a.ID, Probe: 2})
		Reconcile(s, now)
		if served && (a.Action != cluster.Run || w.Paused) {
			t.Fatal("one failed probe retired an established runtime")
		}
		if !served && (a.Action != cluster.Stop || !w.Paused) {
			t.Fatal("cold start stayed unready without a deadline")
		}
	}
}

func TestNewSpecAfterRecoveryPauseUsesDesiredBudget(t *testing.T) {
	s, now := fixture(t, false)
	w, old := s.Workloads["web"], s.Allocations["web-1-1"]
	syncNode(t, s, "A", now, ready(old.ID, 1))
	Reconcile(s, now)
	syncNode(t, s, "A", now, cluster.Observation{ID: old.ID, RuntimeID: old.Observation.RuntimeID, Probe: 2, Error: "start_failed"})
	Reconcile(s, now)
	syncNode(t, s, "A", now, stopped(old))
	last := w.WebSlots[1]
	last.Failures = 5
	w.WebSlots[1] = last
	Reconcile(s, now)
	if w.Reason != "Pending:RecoveryPaused" {
		t.Fatal("expected a paused recovery")
	}
	// A full-spec PUT resets the retry budget but retains the historical spec.
	w.Generation++
	w.Spec.CPU, w.Spec.Revision = 250, "v2"
	last.Failures, last.RetryAfter = 0, time.Time{}
	w.WebSlots[1] = last
	s.Workers["A"].CPU = 250
	s.Workers["B"].Drain, s.Workers["C"].Drain = true, true
	Reconcile(s, now)
	next := s.Allocations["web-1-2"]
	if next == nil || next.Spec != w.Spec || next.Generation != w.Generation || w.NextAttempt != 2 {
		t.Fatalf("history blocked a fitting revision: %+v", w)
	}
}

func TestManualStopForgetsSlotButIdleSleepDoesNot(t *testing.T) {
	for _, manual := range []bool{true, false} {
		s, now := fixture(t, false)
		w, old := s.Workloads["web"], s.Allocations["web-1-1"]
		syncNode(t, s, "A", now, ready(old.ID, 1))
		Reconcile(s, now)
		if manual {
			w.Spec.Replicas = 0
		} else {
			w.Spec.Sleep, w.Sleeping = true, true
		}
		Reconcile(s, now)
		if _, ok := w.WebSlots[1]; ok == manual {
			t.Fatalf("manual=%t, history present=%t", manual, ok)
		}
		syncNode(t, s, "A", now, stopped(old))
		Reconcile(s, now)
		if len(s.Allocations) != 0 || w.NextAttempt != 1 {
			t.Fatal("slot was recreated during stop")
		}
	}
}
