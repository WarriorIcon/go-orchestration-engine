// Exercise unused initialization grants and pinned resizes while other work competes for capacity.

package controller

import (
	"testing"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
)

func TestWriterReturnsOnlyUnusedGrant(t *testing.T) {
	for _, tc := range []struct {
		name                string
		seen, unused, grant bool
	}{
		{"never delivered", false, true, true},
		{"legacy stop", false, false, false},
		{"known runtime contradicts unused claim", true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, now := fixture(t, true)
			w, v := s.Workloads["db"], s.Volumes["V1"]
			first := s.Allocations[v.Owner]
			if tc.seen {
				syncNode(t, s, "A", now, ready(first.ID, 1))
			}
			w.Spec.Replicas = 0
			Reconcile(s, now)
			ack := stopped(first)
			ack.UnusedGrant = tc.unused
			syncNode(t, s, "A", now, ack)
			if v.Owner != "" {
				t.Fatal("missing stop acknowledgment")
			}
			w.Spec.Replicas = 1
			Reconcile(s, now)
			next := s.Allocations[v.Owner]
			if next == nil || next.ID == first.ID || next.Initialize != tc.grant {
				t.Fatalf("unexpected initialization grant on replacement: %+v", next)
			}
		})
	}
}

func TestPinnedResizeRetainsWriterUntilCapacityIsHeld(t *testing.T) {
	s, now := fixture(t, true)
	w, v := s.Workloads["db"], s.Volumes["V1"]
	old := s.Allocations[v.Owner]
	web := s.Allocations["web-1-1"]
	syncNode(t, s, "A", now, ready(old.ID, 1), ready(web.ID, 1))
	w.Spec.CPU = 1600
	w.Generation++
	Reconcile(s, now)
	if old.Action != cluster.Run || w.Reason != "Pending:ResizeCapacity" || !old.Observation.Ready {
		t.Fatal("oversized edit interrupted the healthy writer")
	}
	s.Workloads["web"].Spec.Replicas = 0
	Reconcile(s, now)
	if old.Action != cluster.Run {
		t.Fatal("counted unconfirmed capacity")
	}
	syncNode(t, s, "A", now, ready(old.ID, 2), stopped(web))
	Reconcile(s, now)
	if old.Action != cluster.Stop || old.Spec.CPU != 1500 {
		t.Fatal("expected retirement with immutable assignment")
	}
	cpu, mem := old.Reserved()
	if cpu != 1600 || mem != 1536 {
		t.Fatal("missing resize hold")
	}
	s.Workloads["web"].Spec.Replicas = 1
	Reconcile(s, now)
	for _, a := range s.Allocations {
		if a.Node == "A" && a.ID != old.ID {
			t.Fatal("another service took the resize hold")
		}
	}
	syncNode(t, s, "A", now, stopped(old))
	Reconcile(s, now)
	next := s.Allocations[v.Owner]
	if next == nil || next.ID == old.ID || next.Initialize || next.Spec.CPU != 1600 || next.Node != "A" {
		t.Fatalf("replacement did not use reserved capacity: %+v", next)
	}
}
