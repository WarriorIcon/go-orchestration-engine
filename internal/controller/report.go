// Worker reports refresh observations and can release reservations only with a versioned stop acknowledgment.

package controller

import (
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
)

// Report applies one full inventory in the caller's transaction. Validate it
// before advancing the heartbeat so a rejected message cannot renew a lease.
func Report(s *cluster.State, r cluster.Report, now time.Time) error {
	w := s.Workers[r.Node]
	if w == nil || r.Session == "" || w.Session != r.Session || r.Sequence <= w.Sequence {
		return errors.New("unknown worker, stale session or non-increasing sequence")
	}
	// A new process may start at sequence one. Its journal must still
	// remember all plans this worker previously acknowledged.
	if r.Applied < w.LastApplied || r.Applied > w.Version {
		return errors.New("invalid applied plan version")
	}
	observed := make(map[string]cluster.Observation, len(r.Inventory))
	for _, o := range r.Inventory {
		if _, duplicate := observed[o.ID]; duplicate || o.ID == "" {
			return errors.New("invalid or duplicate inventory ID")
		}
		if a := s.Allocations[o.ID]; a != nil && a.Node != w.ID {
			return errors.New("allocation belongs to another worker")
		}
		observed[o.ID] = o
	}
	w.LastSeen, w.Sequence, w.LastApplied = now, r.Sequence, r.Applied
	for _, id := range slices.Sorted(maps.Keys(s.Allocations)) {
		a := s.Allocations[id]
		if a.Node != w.ID {
			continue
		}
		o, found := observed[id]
		if !found {
			// Absence invalidates a route, but is not proof of a completed stop.
			a.Observation.Ready = false
			a.Fresh = time.Time{}
			continue
		}
		if a.Action == cluster.Stop {
			identityMatches := a.Observation.RuntimeID == "" || o.RuntimeID == a.Observation.RuntimeID
			if identityMatches && o.Stopped && !o.Ready && o.Error == "" && o.StopVersion == a.StopVersion && r.Applied >= a.StopVersion {
				release(s, a, o, now)
			}
			continue
		}
		observe(a, o, now)
	}
	return nil
}

func observe(a *cluster.Allocation, o cluster.Observation, now time.Time) {
	previous := a.Observation
	if previous.RuntimeID != "" {
		if o.RuntimeID != "" && o.RuntimeID != previous.RuntimeID {
			o.Error = "identity_blocked"
		}
		if o.RuntimeID == "" {
			o.Ready = false
		}
		o.RuntimeID = previous.RuntimeID
	}
	if o.Stopped || o.RuntimeID == "" || o.Error != "" || (a.Spec.Kind == cluster.Web && o.Address == "") {
		o.Ready = false
	}
	if o.Probe <= previous.Probe {
		// A cached success cannot revive a withdrawn route or change its address.
		o.Probe = previous.Probe
		o.Ready = o.Ready && previous.Ready && previous.Address == o.Address
	} else if o.Ready {
		a.Fresh = now
	}
	if !o.Ready {
		a.Fresh = time.Time{}
	}
	a.Observation = o
}

func release(s *cluster.State, a *cluster.Allocation, stop cluster.Observation, now time.Time) {
	if a.Spec.Kind == cluster.Writer {
		v := s.Volumes[a.Spec.Volume]
		if v == nil || v.UID != a.UID || v.Owner != a.ID || v.Home != a.Node {
			return
		}
		// Only a journaled, unused first grant may be returned. Mere absence
		// of a container or a legacy acknowledgment cannot authorize a new disk.
		if a.Initialize && stop.UnusedGrant && stop.RuntimeID == "" && a.Observation.RuntimeID == "" {
			v.Initialized = false
		}
		v.Owner = ""
	}
	delete(s.Allocations, a.ID)
	s.Workers[a.Node].Version++
	s.Record(now, a.UID, "release", "StopConfirmed", a.ID)
}

// Plan returns a stable, complete snapshot including every unacknowledged stop.
func Plan(s *cluster.State, node string) cluster.Plan {
	w := s.Workers[node]
	if w == nil {
		return cluster.Plan{}
	}
	p := cluster.Plan{Node: node, Session: w.Session, Sequence: w.Sequence, Version: w.Version}
	for _, id := range slices.Sorted(maps.Keys(s.Allocations)) {
		a := s.Allocations[id]
		if a.Node == node {
			p.Assignments = append(p.Assignments, a.Assignment)
		}
	}
	return p
}
