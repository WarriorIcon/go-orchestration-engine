// These tests verify safe rollout, pause, scaling and wake behavior under competing updates.

package controller

import (
	"testing"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
)

func TestRolloutCutsOverBeforeDrain(t *testing.T) {
	s, now := fixture(t, false)
	w, old := s.Workloads["web"], s.Allocations["web-1-1"]
	syncNode(t, s, "A", now, ready(old.ID, 1))
	w.Spec.Revision = "v2"
	w.Generation++
	Reconcile(s, now)
	candidate := s.Allocations["web-1-2"]
	if candidate.Selected || !old.Routable(now) {
		t.Fatal("unready candidate took traffic")
	}
	syncNode(t, s, "A", now, ready(old.ID, 2), ready(candidate.ID, 1))
	Reconcile(s, now)
	if !candidate.Routable(now) || old.Routable(now) || old.Action != cluster.Run {
		t.Fatal("invalid cutover")
	}
	now = now.Add(drainTime - time.Second)
	syncNode(t, s, "A", now, ready(candidate.ID, 2))
	Reconcile(s, now)
	if old.Action != cluster.Run {
		t.Fatal("drain ended early")
	}
	now = now.Add(time.Second)
	Reconcile(s, now)
	if old.Action != cluster.Stop || len(s.Allocations) != 2 {
		t.Fatal("missing stop or premature release")
	}
	syncNode(t, s, "A", now, stopped(old), ready(candidate.ID, 3))
	Reconcile(s, now)
	if len(s.Allocations) != 1 || w.Reason != "Serving" {
		t.Fatalf("rollout failed: %+v", w)
	}
}

func TestFailedRolloutPausesAndRetainsLastHealthyRoute(t *testing.T) {
	s, now := fixture(t, false)
	w, old := s.Workloads["web"], s.Allocations["web-1-1"]
	syncNode(t, s, "A", now, ready(old.ID, 1))
	w.Spec.Revision = "broken"
	Reconcile(s, now)
	candidate := s.Allocations["web-1-2"]
	now = now.Add(startTimeout)
	syncNode(t, s, "A", now, ready(old.ID, 2))
	Reconcile(s, now)
	if !w.Paused || candidate.Action != cluster.Stop || !old.Routable(now) {
		t.Fatal("failed candidate did not pause safely")
	}
	syncNode(t, s, "A", now, ready(old.ID, 3), stopped(candidate))
	Reconcile(s, now)
	if len(s.Allocations) != 1 || !old.Routable(now) {
		t.Fatal("paused revision retried or displaced the working target")
	}
}

func TestWorkerLossDuringBrokenRolloutRestoresPreviousRevision(t *testing.T) {
	for _, phase := range []string{"candidate pending", "rollout paused", "no spare capacity"} {
		t.Run(phase, func(t *testing.T) {
			s, now := fixture(t, true)
			w := s.Workloads["web"]
			w.Spec.Replicas = 2
			Reconcile(s, now)
			first, second := s.Allocations["web-1-1"], s.Allocations["web-2-2"]
			syncNode(t, s, "A", now, ready(first.ID, 1))
			syncNode(t, s, "B", now, ready(second.ID, 1))
			w.Generation++
			w.Spec.Revision = "broken"
			w.Spec.CPU = 1000
			Reconcile(s, now)
			candidate := s.Allocations["web-1-3"]
			if phase != "candidate pending" {
				now = now.Add(startTimeout)
				syncNode(t, s, "A", now, ready(first.ID, 2))
				syncNode(t, s, "B", now, ready(second.ID, 2))
				Reconcile(s, now)
				if !w.Paused {
					t.Fatal("expected readiness timeout")
				}
			}
			now = now.Add(cluster.Expiry)
			syncNode(t, s, "A", now, ready(first.ID, 3))
			if phase != "no spare capacity" {
				syncNode(t, s, "C", now)
			}
			Reconcile(s, now)
			if phase == "no spare capacity" {
				if second.Action != cluster.Run || w.NextAttempt != 3 {
					t.Fatal("retired before a replacement fit")
				}
				syncNode(t, s, "C", now)
				Reconcile(s, now)
			}
			fallback := s.Allocations["web-2-4"]
			if fallback == nil || !fallback.Selected || fallback.Node != "C" || fallback.Spec != second.Spec ||
				fallback.Generation != second.Generation || second.Action != cluster.Stop || candidate.Selected {
				t.Fatalf("incorrect fallback: %+v, events=%+v", fallback, s.Events)
			}
			syncNode(t, s, "C", now, ready(fallback.ID, 1))
			Reconcile(s, now)
			if !fallback.Routable(now) || !first.Routable(now) || w.NextAttempt != 4 {
				t.Fatal("recovery restarted a broken revision or failed to restore both routes")
			}
		})
	}
}

func TestRolloutNeedsSurgeCapacity(t *testing.T) {
	s, now := fixture(t, false)
	s.Workers["B"].Drain = true
	s.Workers["C"].Drain = true
	s.Workers["A"].CPU = 500
	old := s.Allocations["web-1-1"]
	syncNode(t, s, "A", now, ready(old.ID, 1))
	s.Workloads["web"].Spec.Revision = "v2"
	Reconcile(s, now)
	if len(s.Allocations) != 1 || !old.Routable(now) {
		t.Fatal("unavailable surge displaced old target")
	}
}

func TestWakeWaitsForStopAndManualScaleWins(t *testing.T) {
	s, now := fixture(t, false)
	w, old := s.Workloads["web"], s.Allocations["web-1-1"]
	w.Spec.Sleep = true
	w.Sleeping = true
	Reconcile(s, now)
	w.Sleeping = false
	for range 100 {
		Reconcile(s, now)
	}
	if old.Action != cluster.Stop || w.NextAttempt != 1 {
		t.Fatal("wake bypassed pending sleep stop")
	}
	syncNode(t, s, "A", now, stopped(old))
	for range 100 {
		Reconcile(s, now)
	}
	if w.NextAttempt != 2 {
		t.Fatal("wake did not produce exactly one start")
	}
	w.Spec.Replicas = 0
	Reconcile(s, now)
	a := s.Allocations["web-1-2"]
	syncNode(t, s, "A", now, ready(a.ID, 1))
	Reconcile(s, now)
	if a.Routable(now) || a.Action != cluster.Stop || w.NextAttempt != 2 {
		t.Fatal("late ready undid operator stop")
	}
}

func TestFailedStartBacksOffAndPauses(t *testing.T) {
	s, now := fixture(t, false)
	w := s.Workloads["web"]
	for i := 1; i <= 5; i++ {
		plan := Plan(s, "A")
		if len(plan.Assignments) != 1 {
			t.Fatalf("attempt %d had plan %+v", i, plan)
		}
		a := s.Allocations[plan.Assignments[0].ID]
		syncNode(t, s, "A", now, cluster.Observation{ID: a.ID, Error: "start_failed"})
		Reconcile(s, now)
		syncNode(t, s, "A", now, stopped(a))
		Reconcile(s, now)
		if len(s.Allocations) != 0 || w.Failures != i {
			t.Fatal("immediate retry or duplicate failure")
		}
		if i < 5 {
			now = w.RetryAfter
			syncNode(t, s, "A", now)
			Reconcile(s, now)
		}
	}
	if !w.Paused {
		t.Fatal("failed revision did not pause")
	}
}
