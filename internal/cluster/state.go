// Package cluster defines the durable facts shared by the planner, agents and operator API.
package cluster

import "time"

const (
	Web      = "web"
	Writer   = "writer"
	Run      = "run"
	Stop     = "stop"
	Expiry   = 10 * time.Second
	ProbeTTL = 6 * time.Second
)

type Spec struct {
	Kind     string `json:"kind"`
	Revision string `json:"revision"`
	Replicas int    `json:"replicas"`
	CPU      int    `json:"cpu"`
	Memory   int    `json:"memory"`
	Volume   string `json:"volume,omitempty"`
	Policy   string `json:"policy,omitempty"`
	Sleep    bool   `json:"sleep,omitempty"`
}

type Workload struct {
	UID, Name                 string
	Generation, Observed      int64
	Spec                      Spec
	Deleted, Paused, Sleeping bool
	LastDemand                time.Time
	RetryAfter                time.Time
	Reason                    string
	Failures                  int
	NextAttempt               int64
}

type Worker struct {
	ID, Session       string
	BootID            string `json:",omitempty"`
	CPU, Memory       int
	Drain             bool
	LastSeen          time.Time
	Sequence, Version int64
	LastApplied       int64
}

type Assignment struct {
	ID, UID, Node string
	Slot          int
	Generation    int64
	Spec          Spec
	Action        string
	StopVersion   int64
	Initialize    bool
}

type Observation struct {
	ID, RuntimeID, Address, Error string
	Ready, Stopped                bool
	StopVersion                   int64
	Probe                         int64
}

type Allocation struct {
	Assignment
	Observation              Observation
	Selected                 bool
	Created, Fresh, Draining time.Time
}

type Report struct {
	Node, Session     string
	Sequence, Applied int64
	Inventory         []Observation
}

type Plan struct {
	Node, Session     string
	Sequence, Version int64
	Assignments       []Assignment
}

type Volume struct {
	ID, Home, UID, Owner string
	Initialized          bool
}

type Event struct {
	At                              time.Time
	UID, Action, Reason, Allocation string
}

type Receipt struct {
	Hash   string
	Status int
	Body   string
}

type State struct {
	Workloads   map[string]*Workload // keyed by UID, including tombstones
	Workers     map[string]*Worker
	Allocations map[string]*Allocation
	Volumes     map[string]*Volume
	Requests    map[string]Receipt
	Events      []Event
	Started     time.Time
}

func New(now time.Time) *State {
	s := &State{
		Workloads: map[string]*Workload{}, Workers: map[string]*Worker{},
		Allocations: map[string]*Allocation{}, Requests: map[string]Receipt{},
		Volumes: map[string]*Volume{"V1": {ID: "V1", Home: "A"}}, Started: now,
	}
	for _, id := range []string{"A", "B", "C"} {
		s.Workers[id] = &Worker{ID: id, CPU: 2000, Memory: 2048}
	}
	return s
}

func (s *State) Record(now time.Time, uid, action, reason, allocation string) {
	s.Events = append(s.Events, Event{now, uid, action, reason, allocation})
	if len(s.Events) > 256 {
		s.Events = s.Events[len(s.Events)-256:]
	}
}

func (s *State) Find(name string) *Workload {
	for _, w := range s.Workloads {
		if w.Name == name && !w.Deleted {
			return w
		}
	}
	return nil
}

func (a *Allocation) Routable(now time.Time) bool {
	return a.Spec.Kind == Web && a.Selected && a.Action == Run && a.Observation.Ready && !a.Fresh.IsZero() && now.Sub(a.Fresh) < ProbeTTL && !now.Before(a.Fresh)
}
