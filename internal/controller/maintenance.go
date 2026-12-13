// Suspend retires running attempts while retaining the operator's desired specifications.

package controller

import (
	"maps"
	"slices"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
)

func Suspend(s *cluster.State, now time.Time) {
	for _, id := range slices.Sorted(maps.Keys(s.Allocations)) {
		a := s.Allocations[id]
		r := reconciler{s: s, w: s.Workloads[a.UID], now: now}
		r.stop(a, "Maintenance")
	}
	for _, w := range s.Workloads {
		if !w.Deleted {
			w.Reason = "Suspended"
		}
	}
}
