// Package rpc translates a versioned worker protocol into cluster observations and plans.
package rpc

import (
	pb "github.com/WarriorIcon/go-orchestration-engine/api/worker/v1"
	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
)

func encodeReport(r cluster.Report) *pb.Report {
	out := &pb.Report{Node: r.Node, Session: r.Session, Sequence: r.Sequence, Applied: r.Applied}
	for _, v := range r.Inventory {
		out.Inventory = append(out.Inventory, &pb.Observation{
			Id: v.ID, RuntimeId: v.RuntimeID, Address: v.Address, Error: v.Error,
			Ready: v.Ready, Stopped: v.Stopped, StopVersion: v.StopVersion, Probe: v.Probe,
			UnusedGrant: v.UnusedGrant,
		})
	}
	return out
}

func decodeReport(r *pb.Report) cluster.Report {
	out := cluster.Report{Node: r.Node, Session: r.Session, Sequence: r.Sequence, Applied: r.Applied}
	for _, v := range r.Inventory {
		out.Inventory = append(out.Inventory, cluster.Observation{
			ID: v.GetId(), RuntimeID: v.GetRuntimeId(), Address: v.GetAddress(), Error: v.GetError(),
			Ready: v.GetReady(), Stopped: v.GetStopped(), StopVersion: v.GetStopVersion(), Probe: v.GetProbe(),
			UnusedGrant: v.GetUnusedGrant(),
		})
	}
	return out
}

func encodePlan(p cluster.Plan) *pb.Plan {
	out := &pb.Plan{Node: p.Node, Session: p.Session, Sequence: p.Sequence, Version: p.Version}
	for _, a := range p.Assignments {
		spec := a.Spec
		out.Assignments = append(out.Assignments, &pb.Assignment{
			Id: a.ID, Uid: a.UID, Node: a.Node, Slot: int32(a.Slot), Generation: a.Generation,
			Action: a.Action, StopVersion: a.StopVersion, Initialize: a.Initialize,
			Spec: &pb.Spec{
				Kind: spec.Kind, Revision: spec.Revision, Replicas: int32(spec.Replicas),
				Cpu: int32(spec.CPU), Memory: int32(spec.Memory), Volume: spec.Volume,
				Policy: spec.Policy, Sleep: spec.Sleep,
			},
		})
	}
	return out
}

func decodePlan(p *pb.Plan) cluster.Plan {
	out := cluster.Plan{Node: p.Node, Session: p.Session, Sequence: p.Sequence, Version: p.Version}
	for _, a := range p.Assignments {
		v := a.GetSpec()
		out.Assignments = append(out.Assignments, cluster.Assignment{
			ID: a.GetId(), UID: a.GetUid(), Node: a.GetNode(), Slot: int(a.GetSlot()), Generation: a.GetGeneration(),
			Action: a.GetAction(), StopVersion: a.GetStopVersion(), Initialize: a.GetInitialize(),
			Spec: cluster.Spec{
				Kind: v.GetKind(), Revision: v.GetRevision(), Replicas: int(v.GetReplicas()),
				CPU: int(v.GetCpu()), Memory: int(v.GetMemory()), Volume: v.GetVolume(),
				Policy: v.GetPolicy(), Sleep: v.GetSleep(),
			},
		})
	}
	return out
}
