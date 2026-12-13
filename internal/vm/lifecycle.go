// Package vm models asynchronous guest provisioning on a separate simulated compute cluster.
package vm

import (
	"errors"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
	"github.com/WarriorIcon/go-orchestration-engine/internal/scheduler"
)

// Pool describes a provider's available quota for one machine shape.
type Pool struct {
	Cluster, Zone, Shape string
	Worker               scheduler.Worker
}

// Record is the caller's durable allocation. Commit the request ID and quota
// reservation before making the first provider call.
type Record struct {
	Assignment                         cluster.Assignment
	Cluster, Zone, Shape               string
	RequestID, OperationID, InstanceID string
	Deadline                           time.Time
	Booted, Ready, Released            bool
}

func Reserve(a cluster.Assignment, clusterID, zone, shape string, pools []Pool, now time.Time) (Record, error) {
	if a.ID == "" || a.UID == "" || a.Action != cluster.Run || a.Spec.Kind != cluster.Web || a.Spec.Volume != "" ||
		clusterID == "" || zone == "" || shape == "" {
		return Record{}, errors.New("expected a stateless assignment, cluster, zone and machine shape")
	}
	var workers []scheduler.Worker
	for _, p := range pools {
		if p.Cluster == clusterID && p.Zone == zone && p.Shape == shape {
			workers = append(workers, p.Worker)
		}
	}
	req := scheduler.Request{Runtime: "vm", Need: scheduler.Resources{CPU: a.Spec.CPU, Memory: a.Spec.Memory}}
	node, reason := scheduler.Choose(req, workers, scheduler.Pack)
	if node == "" {
		return Record{}, errors.New(string(reason))
	}
	a.Node = node
	return Record{Assignment: a, Cluster: clusterID, Zone: zone, Shape: shape,
		RequestID: clusterID + "/" + a.ID, Deadline: now.Add(3 * time.Minute)}, nil
}

// The provider must deduplicate creates and close the request ID on termination.
// A negative lookup by itself cannot prove a timed-out create will never land.
type Provider interface {
	Lookup(requestID string) (Operation, bool, error)
	Create(Record) (Operation, error)
	Terminate(requestID string) error
}

type Operation struct {
	RequestID, OperationID, InstanceID  string
	Provisioned, GuestReady, Terminated bool
}

// Step performs one poll. It never waits for the VM to boot or terminate.
func Step(r *Record, p Provider, now time.Time) error {
	r.Ready = false
	if r.Released {
		return nil
	}
	op, found, err := p.Lookup(r.RequestID)
	if err != nil {
		return err
	}
	if !found {
		if r.OperationID != "" {
			return errors.New("provider lost a previously observed operation")
		}
		if r.Assignment.Action == cluster.Stop || !now.Before(r.Deadline) {
			r.Assignment.Action = cluster.Stop
			return p.Terminate(r.RequestID)
		}
		op, err = p.Create(*r)
		if err != nil {
			return err
		}
	}
	if op.RequestID != r.RequestID || op.OperationID == "" ||
		(r.OperationID != "" && op.OperationID != r.OperationID) ||
		(r.InstanceID != "" && op.InstanceID != r.InstanceID) {
		return errors.New("provider identity mismatch")
	}
	r.OperationID, r.InstanceID = op.OperationID, op.InstanceID
	if op.Terminated {
		r.Assignment.Action = cluster.Stop
		r.Released = true
		return nil
	}
	ready := op.InstanceID != "" && op.Provisioned && op.GuestReady
	if r.Assignment.Action == cluster.Stop || (!r.Booted && !now.Before(r.Deadline)) {
		r.Assignment.Action = cluster.Stop
		return p.Terminate(r.RequestID)
	}
	r.Ready = ready
	r.Booted = r.Booted || ready
	return nil
}
