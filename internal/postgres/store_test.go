// Exercise the recovery grace period when the first worker returns before its peers.

package postgres

import (
	"testing"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
	"github.com/WarriorIcon/go-orchestration-engine/internal/controller"
)

func TestFirstReportAfterStoreInterruption(t *testing.T) {
	now := time.Unix(1_800_000_000, 0).UTC()
	before := now.Add(-time.Minute)
	s := cluster.New(before)
	for _, w := range s.Workers {
		w.Session = "active"
		w.Sequence = 1
		w.LastSeen = before
	}
	s.Workloads["web"] = &cluster.Workload{UID: "web", Name: "web", Generation: 1, Spec: cluster.Spec{Kind: "web", Revision: "v1", Replicas: 1, CPU: 100, Memory: 128}}
	controller.Reconcile(s, before)
	for _, a := range s.Allocations {
		if a.Node != "A" {
			t.Fatal("expected A")
		}
		a.Observation = cluster.Observation{RuntimeID: "old", Ready: true, Probe: 4}
		a.Fresh = before
	}
	beginWindow(s, now, "resync")
	for _, node := range []string{"B", "A"} {
		r := cluster.Report{Node: node, Session: "active", Sequence: 2}
		if err := controller.Report(s, r, now); err != nil {
			t.Fatal(err)
		}
		controller.Reconcile(s, now)
		if s.Workloads["web"].NextAttempt != 1 || len(s.Allocations) != 1 {
			t.Fatal("fresh worker displaced an unobserved peer")
		}
		for _, a := range s.Allocations {
			if a.Observation.Ready || !a.Fresh.IsZero() {
				t.Fatal("reused pre-outage readiness")
			}
		}
		now = now.Add(time.Second)
	}
}
