// Verify certified unused grants and distinguish failed starts from lost Docker replies.

package worker

import (
	"context"
	"errors"
	"testing"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
)

func TestCancelBeforeCreateReturnsGrantAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	f := &fake{}
	d := desired()
	d.Action, d.StopVersion, d.Initialize = cluster.Stop, 2, true
	for range 2 {
		a := openAgent(t, dir, f)
		if err := a.Apply(plan(d, 2)); err != nil {
			t.Fatal(err)
		}
		o := check(t, a, d)
		if !o.Stopped || !o.UnusedGrant || o.RuntimeID != "" || f.creates != 0 {
			t.Fatal("lost proof for unused first grant", o)
		}
		if err := a.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

type rejectedCreate struct{ fake }

func (f *rejectedCreate) Create(context.Context, cluster.Assignment) (string, error) {
	return "", ErrCreateNotSubmitted
}

func TestPreflightRejectionAllowsStopButKeepsVolumeClaim(t *testing.T) {
	a, err := New(t.TempDir(), &rejectedCreate{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	d := desired()
	d.Initialize = true
	if err := a.Apply(plan(d, 1)); err != nil {
		t.Fatal(err)
	}
	if o := check(t, a, d); o.Error != "identity_blocked" {
		t.Fatal(o)
	}
	d.Action, d.StopVersion = cluster.Stop, 2
	if err := a.Apply(plan(d, 2)); err != nil {
		t.Fatal(err)
	}
	if o := check(t, a, d); !o.Stopped || o.UnusedGrant {
		t.Fatal("a volume operation might have run, but no container create was submitted", o)
	}
}

type lostStart struct{ fake }

func (f *lostStart) Start(context.Context, string) error {
	f.starts++
	return errors.New("unconfirmed start")
}

func TestResolveStartByIdentity(t *testing.T) {
	for _, running := range []bool{true, false} {
		f := &lostStart{}
		a, err := New(t.TempDir(), f)
		if err != nil {
			t.Fatal(err)
		}
		d := desired()
		if err := a.Apply(plan(d, 1)); err != nil {
			t.Fatal(err)
		}
		if o := check(t, a, d); o.Error != "start_unconfirmed" {
			t.Fatal(o)
		}
		f.instance.Running, f.instance.Created, f.healthy = running, !running, true
		for range 3 {
			o := check(t, a, d)
			if running && o.Error != "" || !running && o.Error != "start_failed" || f.starts != 1 || f.creates != 1 {
				t.Fatalf("running=%v observation=%+v starts=%d", running, o, f.starts)
			}
		}
		if err := a.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
