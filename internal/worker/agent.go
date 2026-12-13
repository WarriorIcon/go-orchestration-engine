// Package worker serializes runtime changes while heartbeats read recent inventory independently.
package worker

import (
	"context"
	"errors"
	"maps"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
)

type Instance struct {
	ID, Address      string
	Running, Created bool
}

// ErrCreateNotSubmitted is reserved for a local rejection before the container
// create command ran. It makes no assertion about prior volume operations.
var ErrCreateNotSubmitted = errors.New("container create not submitted")

// Inspect returns an empty instance only after checking identity and all relevant mounts.
type Runtime interface {
	Inspect(context.Context, cluster.Assignment) (Instance, error)
	Create(context.Context, cluster.Assignment) (string, error)
	Start(context.Context, string) error
	Remove(context.Context, string) error
	Probe(context.Context, cluster.Assignment, Instance) bool
}

type sample struct {
	item      cluster.Observation
	at        time.Time
	successes int
}

type Agent struct {
	runtime  Runtime
	dir      string
	lock     *os.File
	mu       sync.Mutex
	state    journal
	fatal    error
	wake     chan struct{}
	lastPlan time.Time
	samples  map[string]sample
	sequence int64
}

// Apply accepts only a full plan already matched to the current RPC and session by the caller.
func (a *Agent) Apply(plan cluster.Plan) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.fatal != nil {
		return a.fatal
	}
	if plan.Node == "" || (a.state.Node != "" && plan.Node != a.state.Node) || plan.Version < a.state.Version {
		return errors.New("foreign or stale worker plan")
	}
	next := make(map[string]cluster.Assignment, len(plan.Assignments))
	for _, d := range plan.Assignments {
		if d.Node != plan.Node || d.ID == "" || d.UID == "" || next[d.ID].ID != "" ||
			(d.Action != cluster.Run && d.Action != cluster.Stop) ||
			(d.Action == cluster.Stop && (d.StopVersion <= 0 || d.StopVersion > plan.Version)) {
			return errors.New("invalid or duplicate assignment")
		}
		if old, ok := a.state.Desired[d.ID]; ok &&
			(old.UID != d.UID || old.Spec.Kind != d.Spec.Kind || old.Spec.Revision != d.Spec.Revision ||
				old.Spec.Volume != d.Spec.Volume || (old.Action == cluster.Stop && d.Action != cluster.Stop)) {
			return errors.New("allocation identity or retirement changed")
		}
		next[d.ID] = d
	}
	for id := range a.state.Desired {
		if _, ok := next[id]; !ok && a.state.Records[id].Stopped == 0 {
			return errors.New("assignment omitted without a certified stop")
		}
	}
	if a.state.Node != "" && plan.Version == a.state.Version && !maps.Equal(next, a.state.Desired) {
		return errors.New("conflicting plans at one version")
	}
	if plan.Version != a.state.Version || a.state.Node == "" {
		for id, old := range a.state.Desired {
			if _, ok := next[id]; !ok {
				delete(a.state.Records, id)
			}
			if old.Action != next[id].Action {
				delete(a.samples, id)
			}
		}
		a.state.Desired, a.state.Node, a.state.Version = next, plan.Node, plan.Version
		if err := a.save(); err != nil {
			return err
		}
		select {
		case a.wake <- struct{}{}:
		default:
		}
	}
	a.lastPlan = time.Now()
	return nil
}

// Inventory never refreshes a cached probe by reading it again.
func (a *Agent) Inventory() (int64, []cluster.Observation) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out []cluster.Observation
	for id := range a.state.Desired {
		s, ok := a.samples[id]
		if !ok {
			continue
		}
		item := s.item
		if time.Since(s.at) > 2*time.Second {
			item.Ready = false
		}
		out = append(out, item)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return a.state.Version, out
}

// Run uses one local executor, including for every operation against the writer volume.
func (a *Agent) Run(ctx context.Context) error {
	ticker := time.NewTicker(700 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-a.wake:
		case <-ticker.C:
		}
		a.mu.Lock()
		err := a.fatal
		var jobs []cluster.Assignment
		if !a.lastPlan.IsZero() {
			for _, d := range a.state.Desired {
				jobs = append(jobs, d)
			}
		}
		a.mu.Unlock()
		if err != nil {
			return err
		}
		sort.Slice(jobs, func(i, j int) bool {
			if jobs[i].Action != jobs[j].Action {
				return jobs[i].Action == cluster.Stop
			}
			return jobs[i].ID < jobs[j].ID
		})
		for _, d := range jobs {
			if ctx.Err() != nil {
				return nil
			}
			call, cancel := context.WithTimeout(ctx, 16*time.Second)
			a.reconcile(call, d)
			cancel()
		}
	}
}

// An outstanding create cannot be disproved by observing an empty inventory.
func (a *Agent) reconcile(ctx context.Context, d cluster.Assignment) {
	a.mu.Lock()
	rec := a.state.Records[d.ID]
	a.mu.Unlock()
	item := cluster.Observation{ID: d.ID, RuntimeID: rec.RuntimeID}
	defer func() { a.publish(d, item) }()
	if rec.Stopped != 0 {
		item.Stopped, item.StopVersion, item.UnusedGrant = true, rec.Stopped, rec.UnusedGrant
		return
	}
	instance, err := a.runtime.Inspect(ctx, d)
	if err != nil || (instance.ID != "" && rec.RuntimeID != "" && rec.RuntimeID != instance.ID) ||
		(instance.ID == "" && rec.Pending == "create") {
		item.Error = "identity_blocked"
		return
	}
	if instance.ID != "" {
		item.RuntimeID = instance.ID
		rec.RuntimeID = instance.ID
		if rec.Pending == "create" || (rec.Pending == "start" && instance.Running) {
			rec.Pending = ""
		}
		if !a.record(d, rec, false) {
			return
		}
	}
	if d.Action == cluster.Stop {
		if instance.ID != "" {
			rec.Pending = "remove"
			if !a.record(d, rec, false) || a.runtime.Remove(ctx, instance.ID) != nil {
				return
			}
		}
		post, err := a.runtime.Inspect(ctx, d)
		if err != nil || post.ID != "" {
			item.Error = "identity_blocked"
			return
		}
		// Even a failed preflight may already have touched the volume. Only
		// a pristine journal entry proves this grant was never exercised.
		rec.UnusedGrant = d.Initialize && rec == (record{})
		rec.Pending, rec.Stopped = "", d.StopVersion
		if a.record(d, rec, false) {
			item.Stopped, item.StopVersion, item.UnusedGrant = true, d.StopVersion, rec.UnusedGrant
		}
		return
	}
	if instance.ID == "" {
		if rec.RuntimeID != "" {
			item.Error = "start_failed"
			return
		}
		rec.Pending = "create"
		if !a.record(d, rec, true) {
			return
		}
		id, err := a.runtime.Create(ctx, d)
		if errors.Is(err, ErrCreateNotSubmitted) {
			rec.Pending = "rejected"
			a.record(d, rec, false)
			item.Error = "identity_blocked"
			return
		}
		if err != nil || id == "" {
			return
		}
		rec.RuntimeID, rec.Pending = id, ""
		item.RuntimeID = id
		// Preserve the ID even when a stop arrived during create.
		if !a.record(d, rec, false) {
			return
		}
		instance = Instance{ID: id, Created: true}
	}
	if instance.Created {
		// A lost start reply may already have taken effect. Inspect first
		// and report a still-unstarted ID to the controller's retry policy.
		if rec.Pending == "start" {
			item.Error = "start_failed"
			return
		}
		rec.Pending = "start"
		if !a.record(d, rec, true) {
			return
		}
		// Even an error may be a lost reply. Resolve it on the next pass.
		if err := a.runtime.Start(ctx, instance.ID); err != nil {
			item.Error = "start_unconfirmed"
		}
		return
	}
	if !instance.Running {
		item.Error = "start_failed"
		return
	}
	item.Address = instance.Address
	probe, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
	defer cancel()
	item.Ready = a.runtime.Probe(probe, d, instance)
}

// record also checks authority immediately before a side effect, outside the runtime call.
func (a *Agent) record(d cluster.Assignment, rec record, launching bool) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	current, ok := a.state.Desired[d.ID]
	if !ok || a.fatal != nil {
		return false
	}
	if launching && (current != d || time.Since(a.lastPlan) > cluster.Expiry/2) {
		return false
	}
	if a.state.Records[d.ID] != rec {
		a.state.Records[d.ID] = rec
		if a.save() != nil {
			return false
		}
	}
	return current == d
}

func (a *Agent) publish(d cluster.Assignment, item cluster.Observation) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.state.Desired[d.ID] != d || a.fatal != nil {
		return
	}
	prev := a.samples[d.ID]
	n := 0
	if item.Ready {
		n = 1
		if prev.item.RuntimeID == item.RuntimeID && time.Since(prev.at) < cluster.ProbeTTL {
			n += prev.successes
		}
	}
	a.sequence++
	item.Probe = a.sequence
	item.Ready = n >= 2
	a.samples[d.ID] = sample{item, time.Now(), n}
}
