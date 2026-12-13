// These tests require exact placement, idempotent creates and an observed termination before quota release.

package vm

import (
	"errors"
	"testing"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
	"github.com/WarriorIcon/go-orchestration-engine/internal/scheduler"
)

func fixture(t *testing.T) (Record, *Simulator, time.Time) {
	t.Helper()
	now := time.Unix(1700000000, 0).UTC()
	a := cluster.Assignment{ID: "web-1-1", UID: "web", Action: cluster.Run,
		Spec: cluster.Spec{Kind: cluster.Web, CPU: 1000, Memory: 1024}}
	target := Pool{Cluster: "guests", Zone: "west", Shape: "small",
		Worker: scheduler.Worker{ID: "pool", Runtime: "vm", Fresh: true, Capacity: scheduler.Resources{CPU: 2000, Memory: 2048}}}
	for _, change := range []func(*Pool){
		func(p *Pool) { p.Cluster = "containers" }, func(p *Pool) { p.Zone = "east" }, func(p *Pool) { p.Shape = "tiny" },
		func(p *Pool) { p.Worker.Runtime = "docker" }, func(p *Pool) { p.Worker.Reserved.CPU = 1500 },
	} {
		other := target
		change(&other)
		if _, err := Reserve(a, "guests", "west", "small", []Pool{other}, now); err == nil {
			t.Fatalf("admitted incompatible pool %+v", other)
		}
	}
	r, err := Reserve(a, "guests", "west", "small", []Pool{target}, now)
	if err != nil {
		t.Fatal(err)
	}
	return r, NewSimulator(), now
}

func TestLostReplyStopDuringBoot(t *testing.T) {
	r, p, now := fixture(t)
	saved := r
	p.LoseNextReply = true
	if !errors.Is(Step(&r, p, now), ErrLostReply) {
		t.Fatal("failure injection missed")
	}
	r = saved
	if err := Step(&r, p, now); err != nil || r.OperationID == "" || r.Ready {
		t.Fatalf("recovery: %+v %v", r, err)
	}
	r.Assignment.Action = cluster.Stop
	if err := Step(&r, p, now); err != nil || r.Released {
		t.Fatal("released quota before confirmation")
	}
	p.Boot(r.RequestID, true)
	if err := Step(&r, p, now); err != nil || r.Ready || r.InstanceID == "" || r.Released {
		t.Fatal("late boot escaped retirement")
	}
	p.ConfirmTermination(r.RequestID)
	if err := Step(&r, p, now); err != nil || !r.Released {
		t.Fatal("termination failed to release quota")
	}
	p.Boot(r.RequestID, true)
	if err := Step(&r, p, now); err != nil || p.Creates != 1 || r.Ready {
		t.Fatal("retired VM revived")
	}
}

func TestGuestReadinessAndIdentity(t *testing.T) {
	r, p, now := fixture(t)
	if err := Step(&r, p, now); err != nil {
		t.Fatal(err)
	}
	p.Boot(r.RequestID, false)
	if err := Step(&r, p, now); err != nil || r.Ready {
		t.Fatal("guest routed before ready")
	}
	p.Boot(r.RequestID, true)
	if err := Step(&r, p, now); err != nil || !r.Ready {
		t.Fatal("ready guest unavailable")
	}
	if err := Step(&r, p, r.Deadline); err != nil || !r.Ready {
		t.Fatal("boot deadline killed a healthy guest")
	}
	op := p.operations[r.RequestID]
	op.InstanceID = "foreign"
	p.operations[r.RequestID] = op
	if err := Step(&r, p, now); err == nil || r.Ready || r.Released {
		t.Fatal("foreign guest adopted")
	}
}

func TestBootDeadlineHoldsQuota(t *testing.T) {
	r, p, now := fixture(t)
	if err := Step(&r, p, now); err != nil {
		t.Fatal(err)
	}
	if err := Step(&r, p, r.Deadline); err != nil || r.Released || r.Assignment.Action != cluster.Stop {
		t.Fatal("boot timeout failed to request a safe stop")
	}
}
