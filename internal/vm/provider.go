// Simulator keeps provider-side operations alive independently of the caller's saved records.

package vm

import (
	"errors"
	"fmt"
)

var ErrLostReply = errors.New("provider accepted create but its response was lost")

type Simulator struct {
	LoseNextReply bool
	Creates       int
	operations    map[string]Operation
	stops         map[string]bool
}

func NewSimulator() *Simulator {
	return &Simulator{operations: make(map[string]Operation), stops: make(map[string]bool)}
}

func (s *Simulator) Lookup(key string) (Operation, bool, error) {
	op, found := s.operations[key]
	return op, found, nil
}

func (s *Simulator) Create(r Record) (Operation, error) {
	if op, ok := s.operations[r.RequestID]; ok {
		return op, nil
	}
	s.Creates++
	op := Operation{RequestID: r.RequestID, OperationID: fmt.Sprintf("create-%d", s.Creates)}
	s.operations[r.RequestID] = op
	if s.LoseNextReply {
		s.LoseNextReply = false
		return Operation{}, ErrLostReply
	}
	return op, nil
}

// Boot may complete after termination was requested.
func (s *Simulator) Boot(key string, guestReady bool) {
	op, ok := s.operations[key]
	if !ok || op.Terminated {
		return
	}
	op.InstanceID = "guest-" + op.OperationID
	op.Provisioned, op.GuestReady = true, guestReady
	s.operations[key] = op
}

func (s *Simulator) Terminate(key string) error {
	s.stops[key] = true
	if _, ok := s.operations[key]; !ok {
		// Close even a not-yet-delivered create under this request ID.
		s.operations[key] = Operation{RequestID: key, OperationID: "cancel-" + key, Terminated: true}
	}
	return nil
}

func (s *Simulator) ConfirmTermination(key string) {
	if !s.stops[key] {
		return
	}
	op := s.operations[key]
	op.Terminated, op.GuestReady = true, false
	s.operations[key] = op
}
