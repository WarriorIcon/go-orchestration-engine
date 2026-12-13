// Placement translates durable reservations into a scheduler snapshot before issuing an assignment.

package controller

import (
	"fmt"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
	"github.com/WarriorIcon/go-orchestration-engine/internal/scheduler"
)

func (r reconciler) reserve(slot int, selected bool, home string) (*cluster.Allocation, string) {
	return r.reserveRevision(slot, selected, home, r.w.Spec, r.w.Generation)
}

func (r reconciler) reserveRevision(slot int, selected bool, home string, spec cluster.Spec, generation int64) (*cluster.Allocation, string) {
	s, w := r.s, r.w
	used := make(map[string]scheduler.Resources)
	copies := make(map[string]int)
	for _, a := range s.Allocations {
		// Even retired, unreachable and unready processes still reserve capacity.
		u := used[a.Node]
		u.CPU += a.Spec.CPU
		u.Memory += a.Spec.Memory
		used[a.Node] = u
		if a.UID == w.UID && a.Action == cluster.Run {
			copies[a.Node]++
		}
	}
	nodes := make([]scheduler.Worker, 0, len(s.Workers))
	for _, node := range s.Workers {
		nodes = append(nodes, scheduler.Worker{
			ID: node.ID, Runtime: "docker", Draining: node.Drain, Fresh: r.fresh(node.ID),
			Capacity: scheduler.Resources{CPU: node.CPU, Memory: node.Memory},
			Reserved: used[node.ID], Copies: copies[node.ID],
		})
	}
	policy := scheduler.Policy(w.Spec.Policy)
	if policy == "" || home != "" {
		policy = scheduler.Pack
	}
	request := scheduler.Request{
		Need:    scheduler.Resources{CPU: spec.CPU, Memory: spec.Memory},
		Runtime: "docker", Home: home,
	}
	id, why := scheduler.Choose(request, nodes, policy)
	if id == "" {
		return nil, string(why)
	}
	w.NextAttempt++
	a := &cluster.Allocation{
		Assignment: cluster.Assignment{
			ID: fmt.Sprintf("%s-%d-%d", w.UID, slot, w.NextAttempt), UID: w.UID, Node: id,
			Slot: slot, Generation: generation, Spec: spec, Action: cluster.Run,
		},
		Selected: selected, Created: r.now,
	}
	s.Allocations[a.ID] = a
	s.Workers[id].Version++
	s.Record(r.now, w.UID, "reserve", id, a.ID)
	return a, ""
}
