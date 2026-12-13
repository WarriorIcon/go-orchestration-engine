// Package scheduler selects an eligible worker from a read-only capacity snapshot.
package scheduler

import (
	"math"
	"math/bits"
)

type Policy string

const (
	FirstFit Policy = "first"
	Pack     Policy = "pack"
	Spread   Policy = "spread"
)

type Reason string

const (
	InvalidRequest       Reason = "InvalidRequest"
	NoEligibleWorker     Reason = "NoEligibleWorker"
	InvalidCapacity      Reason = "InvalidCapacity"
	Stale                Reason = "Stale"
	Draining             Reason = "Draining"
	WrongRuntime         Reason = "WrongRuntime"
	WrongHome            Reason = "WrongHome"
	InsufficientCapacity Reason = "InsufficientCapacity"
)

// Resources records CPU in millicores and memory in MiB.
type Resources struct{ CPU, Memory int }

type Worker struct {
	ID, Runtime        string
	Fresh, Draining    bool
	Capacity, Reserved Resources
	Copies             int
}

type Request struct {
	Need          Resources
	Runtime, Home string
}

func (r Resources) valid() bool {
	return r.CPU > 0 && r.Memory > 0 && r.CPU <= math.MaxInt32 && r.Memory <= math.MaxInt32
}

func reject(r Request, w Worker) Reason {
	switch {
	case r.Home != "" && w.ID != r.Home:
		return WrongHome
	case !w.Fresh:
		return Stale
	case w.Draining:
		return Draining
	case w.Runtime != r.Runtime:
		return WrongRuntime
	case w.ID == "" || !w.Capacity.valid() || w.Reserved.CPU < 0 || w.Reserved.Memory < 0:
		return InvalidCapacity
	case w.Capacity.CPU-w.Reserved.CPU < r.Need.CPU || w.Capacity.Memory-w.Reserved.Memory < r.Need.Memory:
		return InsufficientCapacity
	}
	return ""
}

// Choose uses lexical worker IDs for first fit and as the final tie breaker.
// Mixed rejections have no single cause. Inspect the individual workers in that case.
func Choose(r Request, workers []Worker, policy Policy) (string, Reason) {
	if !r.Need.valid() || r.Runtime == "" || (policy != FirstFit && policy != Pack && policy != Spread) {
		return "", InvalidRequest
	}
	var best Worker
	var reason Reason
	for _, w := range workers {
		if why := reject(r, w); why != "" {
			if reason == "" {
				reason = why
			} else if why != reason {
				reason = NoEligibleWorker
			}
			continue
		}
		if best.ID == "" || prefer(w, best, r.Need, policy) {
			best = w
		}
	}
	if best.ID != "" {
		return best.ID, ""
	}
	if reason == "" {
		reason = NoEligibleWorker
	}
	return "", reason
}

// Each score is the sum of two free fractions. The 31-bit capacity bound
// keeps both terms in uint64. Compare the cross products at full precision.
func score(w Worker, need Resources) (uint64, uint64) {
	cpu, mem := uint64(w.Capacity.CPU), uint64(w.Capacity.Memory)
	freeCPU := uint64(w.Capacity.CPU - w.Reserved.CPU - need.CPU)
	freeMem := uint64(w.Capacity.Memory - w.Reserved.Memory - need.Memory)
	return freeCPU*mem + freeMem*cpu, cpu * mem
}

func prefer(a, b Worker, need Resources, policy Policy) bool {
	if policy == Spread && a.Copies != b.Copies {
		return a.Copies < b.Copies
	}
	if policy != FirstFit {
		an, ad := score(a, need)
		bn, bd := score(b, need)
		ah, al := bits.Mul64(an, bd)
		bh, bl := bits.Mul64(bn, ad)
		if ah != bh {
			return ah < bh
		}
		if al != bl {
			return al < bl
		}
	}
	return a.ID < b.ID
}
