// These tests exercise partition recovery, delayed reports and durable retirement barriers.

package controller

import (
	"reflect"
	"testing"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
)

func fixture(t *testing.T, writer bool) (*cluster.State, time.Time) {
	t.Helper()
	now := time.Unix(1700000000, 0).UTC()
	s := cluster.New(now)
	for _, n := range s.Workers {
		n.Session = n.ID
		syncNode(t, s, n.ID, now)
	}
	if writer {
		s.Workloads["db"] = &cluster.Workload{UID: "db", Generation: 1,
			Spec: cluster.Spec{Kind: cluster.Writer, Revision: "v1", Volume: "V1", Replicas: 1, CPU: 1500, Memory: 1536}}
		s.Volumes["V1"].UID = "db"
	}
	s.Workloads["web"] = &cluster.Workload{UID: "web", Generation: 1,
		Spec: cluster.Spec{Kind: cluster.Web, Revision: "v1", Replicas: 1, CPU: 500, Memory: 512}}
	Reconcile(s, now)
	return s, now
}

func syncNode(t *testing.T, s *cluster.State, node string, at time.Time, inventory ...cluster.Observation) {
	t.Helper()
	w := s.Workers[node]
	err := Report(s, cluster.Report{Node: node, Session: w.Session, Sequence: w.Sequence + 1, Applied: w.Version, Inventory: inventory}, at)
	if err != nil {
		t.Fatal(err)
	}
}

func ready(id string, probe int64) cluster.Observation {
	return cluster.Observation{ID: id, RuntimeID: "runtime-" + id, Ready: true, Address: "127.0.0.1:8081", Probe: probe}
}

func stopped(a *cluster.Allocation) cluster.Observation {
	return cluster.Observation{ID: a.ID, RuntimeID: a.Observation.RuntimeID, Stopped: true, StopVersion: a.StopVersion}
}

func TestNewSessionCannotRollBackAppliedPlan(t *testing.T) {
	s, now := fixture(t, true)
	n := s.Workers["A"]
	syncNode(t, s, "A", now)
	if n.LastApplied == 0 {
		t.Fatal("expected an acknowledged plan")
	}
	n.Sequence, n.Session = 0, "new-boot"
	report := cluster.Report{Node: n.ID, Session: n.Session, Sequence: 1, Applied: 0}
	if Report(s, report, now.Add(time.Second)) == nil || n.Sequence != 0 || !n.LastSeen.Equal(now) {
		t.Fatal("lost journal refreshed a worker")
	}
	report.Applied = n.LastApplied
	if err := Report(s, report, now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
}

func TestReportRejectsStaleEvidence(t *testing.T) {
	s, now := fixture(t, false)
	a := s.Allocations["web-1-1"]
	o := ready(a.ID, 1)
	syncNode(t, s, "A", now, o)
	if !a.Routable(now) {
		t.Fatal("fresh healthy target unavailable")
	}
	for _, r := range []cluster.Report{
		{Node: "A", Session: "old", Sequence: 20},
		{Node: "A", Session: "A", Sequence: 2},
		{Node: "A", Session: "A", Sequence: 1},
		{Node: "A", Session: "A", Sequence: 3, Applied: 999},
		{Node: "A", Session: "A", Sequence: 3, Inventory: []cluster.Observation{o, o}},
		{Node: "B", Session: "B", Sequence: 3, Inventory: []cluster.Observation{o}},
	} {
		if Report(s, r, now.Add(time.Second)) == nil || !s.Workers[r.Node].LastSeen.Equal(now) {
			t.Fatalf("accepted invalid heartbeat %+v", r)
		}
	}
	later := now.Add(cluster.ProbeTTL)
	syncNode(t, s, "A", later, o)
	if a.Routable(later) {
		t.Fatal("cached probe renewed a stale route")
	}
	syncNode(t, s, "A", later, ready(a.ID, 2))
	syncNode(t, s, "A", later)
	if a.Routable(later) {
		t.Fatal("missing inventory retained a route")
	}
	syncNode(t, s, "A", later, ready(a.ID, 2))
	if a.Routable(later) {
		t.Fatal("replayed success revived a withdrawn route")
	}
}

func TestRejoinCannotResurrectSupersededAttempt(t *testing.T) {
	s, now := fixture(t, true)
	w := s.Workloads["web"]
	w.Spec.Replicas = 2
	Reconcile(s, now)
	db := s.Volumes["V1"].Owner
	old := s.Allocations["web-1-1"]
	syncNode(t, s, "A", now, ready(db, 1), ready(old.ID, 1))
	now = now.Add(cluster.Expiry)
	syncNode(t, s, "B", now, ready("web-2-2", 1))
	syncNode(t, s, "C", now)
	Reconcile(s, now)
	if old.Action != cluster.Stop || s.Allocations["web-1-3"].Node != "B" || s.Workloads["db"].Reason != "Blocked:WriterUnreachable" {
		t.Fatalf("wrong response to partition: %+v", s.Events)
	}
	plan := Plan(s, "B")
	Reconcile(s, now)
	if !reflect.DeepEqual(plan, Plan(s, "B")) {
		t.Fatal("identical state changed a plan")
	}
	syncNode(t, s, "A", now, ready(db, 2), ready(old.ID, 2))
	Reconcile(s, now)
	if old.Routable(now) || s.Volumes["V1"].Owner != db || s.Workloads["db"].Reason != "Ready" {
		t.Fatal("rejoin selected an obsolete route or failed to adopt the writer")
	}
	if len(s.Allocations) != 4 {
		t.Fatal("retired copy released before proof")
	}
	syncNode(t, s, "A", now, ready(db, 3), stopped(old))
	if len(s.Allocations) != 3 {
		t.Fatal("retired web copy not released")
	}
}

func TestWriterStopRequiresPostStopProof(t *testing.T) {
	s, now := fixture(t, true)
	v, w := s.Volumes["V1"], s.Workloads["db"]
	old := s.Allocations[v.Owner]
	if !old.Initialize {
		t.Fatal("initial writer lacks initialization permission")
	}
	syncNode(t, s, "A", now, ready(old.ID, 1))
	w.Spec.Replicas = 0
	Reconcile(s, now)
	w.Spec.Replicas = 1
	ack := stopped(old)
	n := s.Workers["A"]
	if err := Report(s, cluster.Report{Node: "A", Session: n.Session, Sequence: n.Sequence + 1, Applied: old.StopVersion - 1, Inventory: []cluster.Observation{ack}}, now); err != nil {
		t.Fatal(err)
	}
	for _, inventory := range [][]cluster.Observation{
		nil,
		{ready(old.ID, 2)},
		{{ID: old.ID, Stopped: true, StopVersion: old.StopVersion - 1, RuntimeID: ack.RuntimeID}},
		{{ID: old.ID, Stopped: true, StopVersion: old.StopVersion}},
		{{ID: old.ID, Stopped: true, StopVersion: old.StopVersion, RuntimeID: "another"}},
		{{ID: old.ID, Stopped: true, StopVersion: old.StopVersion, Error: "identity_blocked", RuntimeID: ack.RuntimeID}},
	} {
		syncNode(t, s, "A", now, inventory...)
		Reconcile(s, now)
		if v.Owner != old.ID || s.Allocations[old.ID] != old || w.NextAttempt != 1 {
			t.Fatal("released an uncertain owner")
		}
	}
	syncNode(t, s, "A", now, ack)
	Reconcile(s, now)
	next := s.Allocations[v.Owner]
	if next == nil || next.ID == old.ID || next.Initialize || next.Node != "A" {
		t.Fatalf("replacement violated existing volume identity: %+v", next)
	}
	syncNode(t, s, "A", now, ack)
	if v.Owner != next.ID {
		t.Fatal("old stop acknowledgment cleared a new claim")
	}
}

func TestNoCapacityPreservesOriginalDuringRecovery(t *testing.T) {
	s, now := fixture(t, false)
	now = now.Add(cluster.Expiry)
	Reconcile(s, now)
	a := s.Allocations["web-1-1"]
	if a.Action != cluster.Run || len(s.Allocations) != 1 {
		t.Fatal("retired without a replacement")
	}
	syncNode(t, s, "A", now, ready(a.ID, 1))
	Reconcile(s, now)
	if !a.Routable(now) {
		t.Fatal("original could not resume after pending replacement")
	}
}

func TestNewSessionOrControllerWaitsForReports(t *testing.T) {
	s, now := fixture(t, false)
	now = now.Add(time.Minute)
	syncNode(t, s, "A", now)
	syncNode(t, s, "B", now)
	s.Workers["A"].Sequence = 0
	Reconcile(s, now.Add(time.Second))
	if len(s.Allocations) != 1 {
		t.Fatal("new session caused premature replacement")
	}
	s.Started = now.Add(time.Minute)
	syncNode(t, s, "B", s.Started)
	Reconcile(s, s.Started)
	if len(s.Allocations) != 1 {
		t.Fatal("controller restart caused premature replacement")
	}
}
