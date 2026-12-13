// Prove a delayed create, process restart or stale plan cannot release a reservation early.

package worker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
)

type fake struct {
	instance                     Instance
	creates, starts, removes     int
	uncertain, conflict, healthy bool
}

func (f *fake) Inspect(context.Context, cluster.Assignment) (Instance, error) {
	if f.conflict {
		return Instance{}, errors.New("unexpected mount")
	}
	return f.instance, nil
}

func (f *fake) Create(context.Context, cluster.Assignment) (string, error) {
	f.creates++
	if f.uncertain {
		return "", context.DeadlineExceeded
	}
	f.instance = Instance{ID: "one", Created: true}
	return "one", nil
}

func (f *fake) Start(_ context.Context, id string) error {
	f.starts++
	f.instance = Instance{ID: id, Running: true, Address: "127.0.0.1:1234"}
	return nil
}

func (f *fake) Remove(_ context.Context, id string) error {
	f.removes++
	if f.instance.ID != id {
		return errors.New("wrong runtime")
	}
	f.instance = Instance{}
	return nil
}

func (f *fake) Probe(context.Context, cluster.Assignment, Instance) bool { return f.healthy }

func desired() cluster.Assignment {
	return cluster.Assignment{Node: "A", UID: "db", ID: "db-1", Action: cluster.Run,
		Spec: cluster.Spec{Kind: cluster.Writer, Volume: "V1", Revision: "v1"}}
}

func plan(d cluster.Assignment, version int64) cluster.Plan {
	return cluster.Plan{Node: "A", Version: version, Assignments: []cluster.Assignment{d}}
}

func openAgent(t *testing.T, dir string, f *fake) *Agent {
	t.Helper()
	a, err := New(dir, f)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	return a
}

func check(t *testing.T, a *Agent, d cluster.Assignment) cluster.Observation {
	t.Helper()
	a.reconcile(t.Context(), d)
	_, items := a.Inventory()
	if len(items) != 1 {
		t.Fatalf("expected one observation: %+v", items)
	}
	return items[0]
}

func TestDelayedCreateAndCertifiedStop(t *testing.T) {
	f := &fake{uncertain: true}
	dir := t.TempDir()
	a := openAgent(t, dir, f)
	d := desired()
	if err := a.Apply(plan(d, 41)); err != nil {
		t.Fatal(err)
	}
	check(t, a, d)
	if o := check(t, a, d); o.Error != "identity_blocked" || f.creates != 1 {
		t.Fatal(o, f.creates)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	a = openAgent(t, dir, f)
	old := plan(d, 41)
	d.Action, d.StopVersion = cluster.Stop, 42
	if err := a.Apply(plan(d, 42)); err != nil {
		t.Fatal(err)
	}
	if err := a.Apply(old); err == nil {
		t.Fatal("accepted stale create")
	}
	if o := check(t, a, d); o.Stopped {
		t.Fatal("absence certified an unresolved create")
	}
	f.instance = Instance{ID: "late", Created: true}
	f.conflict = true
	if o := check(t, a, d); o.Stopped || f.removes != 0 {
		t.Fatal("acted on a mount conflict")
	}
	f.conflict = false
	o := check(t, a, d)
	if !o.Stopped || o.StopVersion != 42 || o.Ready || o.Error != "" || f.removes != 1 || f.starts != 0 {
		t.Fatal(o, f)
	}
	if err := a.Apply(cluster.Plan{Node: "A", Version: 43}); err != nil {
		t.Fatal(err)
	}
}

func TestAdoptAfterLostCreateResponse(t *testing.T) {
	dir := t.TempDir()
	f := &fake{uncertain: true, healthy: true}
	a := openAgent(t, dir, f)
	d := desired()
	if err := a.Apply(plan(d, 41)); err != nil {
		t.Fatal(err)
	}
	check(t, a, d)
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	f.instance = Instance{ID: "existing", Running: true}
	a = openAgent(t, dir, f)
	if err := a.Apply(plan(d, 41)); err != nil {
		t.Fatal(err)
	}
	first, second := check(t, a, d), check(t, a, d)
	if first.Ready || !second.Ready || first.Probe >= second.Probe || second.RuntimeID != "existing" ||
		f.creates != 1 || f.starts != 0 {
		t.Fatal(first, second, f)
	}
	f.healthy = false
	if check(t, a, d).Ready {
		t.Fatal("failed probe stayed ready")
	}
	f.instance.ID = "another"
	if o := check(t, a, d); o.Error != "identity_blocked" || o.Ready {
		t.Fatal(o)
	}
	if err := a.Apply(cluster.Plan{Node: "A", Version: 42}); err == nil {
		t.Fatal("forgot a live runtime")
	}
}

func TestExclusiveLockAndMissingJournal(t *testing.T) {
	dir := t.TempDir()
	a := openAgent(t, dir, &fake{})
	if second, err := New(dir, &fake{}); err == nil {
		_ = second.Close()
		t.Fatal("second worker took lock")
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "journal.json")); err != nil {
		t.Fatal(err)
	}
	if _, err := New(dir, &fake{}); err == nil {
		t.Fatal("lost journal treated as new worker")
	}
}

type slowRuntime struct {
	fake
	creating chan struct{}
	resume   chan struct{}
}

func (r *slowRuntime) Create(ctx context.Context, d cluster.Assignment) (string, error) {
	close(r.creating)
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case <-r.resume:
		return r.fake.Create(ctx, d)
	}
}

func TestStopWhileCreateIsInFlight(t *testing.T) {
	r := &slowRuntime{creating: make(chan struct{}), resume: make(chan struct{})}
	a, err := New(t.TempDir(), r)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	d := desired()
	if err := a.Apply(plan(d, 41)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
		if r.starts != 0 || r.removes != 1 {
			t.Errorf("retired container started %d times or removed %d times", r.starts, r.removes)
		}
	}()
	select {
	case <-r.creating:
	case <-ctx.Done():
		t.Fatal("create did not start")
	}
	d.Action, d.StopVersion = cluster.Stop, 42
	if err := a.Apply(plan(d, 42)); err != nil {
		t.Fatal(err)
	}
	if version, items := a.Inventory(); version != 42 || len(items) != 0 {
		t.Fatal("an unfinished stop cannot be acknowledged", version, items)
	}
	close(r.resume)
	for {
		_, items := a.Inventory()
		if len(items) == 1 && items[0].Stopped && items[0].RuntimeID == "one" {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("stop did not complete", items)
		case <-time.After(5 * time.Millisecond):
		}
	}
}
