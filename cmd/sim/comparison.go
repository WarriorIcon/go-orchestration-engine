// Replay an identical mix of short jobs to compare admission, fragmentation and concentration.

package main

import (
	"fmt"
	"io"
	"math/rand/v2"
	"slices"

	"github.com/WarriorIcon/go-orchestration-engine/internal/scheduler"
)

type job struct {
	at, duration, service int
	need                  scheduler.Resources
}

type running struct {
	job
	node string
	end  int
}

type metrics struct {
	first, stranded, expired, completed int
	workerSeconds, peakCopies, waitP95  int
}

func trace(seed uint64) []job {
	rng := rand.New(rand.NewPCG(seed, 2))
	shapes := []scheduler.Resources{
		{CPU: 500, Memory: 512}, {CPU: 1000, Memory: 2048},
		{CPU: 2500, Memory: 1024}, {CPU: 500, Memory: 5120},
	}
	var jobs []job
	for sec := range 90 {
		n := 1 + rng.IntN(5)
		if sec%15 == 0 {
			n += 6
		}
		for range n {
			jobs = append(jobs, job{at: sec, duration: 1 + rng.IntN(10), service: rng.IntN(6), need: shapes[rng.IntN(len(shapes))]})
		}
	}
	return jobs
}

func comparePolicies(out io.Writer, seed uint64) {
	jobs := trace(seed)
	fmt.Fprintf(out, "Simulated jobs=%d seed=%d   6 workers of 4000m and 8192 MiB   retry window=4s\n", len(jobs), seed)
	fmt.Fprintln(out, "policy   first   stranded   complete   expired   p95 wait   worker-s   peak copies")
	for _, p := range []scheduler.Policy{scheduler.FirstFit, scheduler.Pack, scheduler.Spread} {
		m := replay(jobs, p)
		fmt.Fprintf(out, "%-6s   %5d   %8d   %8d   %7d   %7ds   %8d   %11d\n", p, m.first, m.stranded, m.completed, m.expired, m.waitP95, m.workerSeconds, m.peakCopies)
	}
	fmt.Fprintln(out, "Stranded counts first misses despite enough total free resources. Wait covers completed jobs.")
	fmt.Fprintln(out, "Peak copies is the most simultaneous jobs of one service on one worker. Compare cost at equal work.")
}

func replay(jobs []job, p scheduler.Policy) metrics {
	var m metrics
	var active []running
	var pending []job
	var waits []int
	var workers []scheduler.Worker
	for _, id := range []string{"A", "B", "C", "D", "E", "F"} {
		workers = append(workers, scheduler.Worker{ID: id, Runtime: "docker", Fresh: true, Capacity: scheduler.Resources{CPU: 4000, Memory: 8192}})
	}
	for sec := 0; len(jobs)+len(active)+len(pending) > 0; sec++ {
		before := len(active)
		active = slices.DeleteFunc(active, func(r running) bool { return r.end <= sec })
		m.completed += before - len(active)
		for len(jobs) > 0 && jobs[0].at <= sec {
			pending = append(pending, jobs[0])
			jobs = jobs[1:]
		}
		queue := pending[:0]
		for _, j := range pending {
			free := snapshot(workers, active, j.service)
			id, _ := scheduler.Choose(scheduler.Request{Runtime: "docker", Need: j.need}, workers, p)
			if id == "" {
				if sec == j.at && free.CPU >= j.need.CPU && free.Memory >= j.need.Memory {
					m.stranded++
				}
				if sec-j.at >= 4 {
					m.expired++
				} else {
					queue = append(queue, j)
				}
				continue
			}
			if sec == j.at {
				m.first++
			}
			for _, worker := range workers {
				if worker.ID == id {
					m.peakCopies = max(m.peakCopies, 1+worker.Copies)
				}
			}
			active = append(active, running{job: j, node: id, end: sec + j.duration})
			waits = append(waits, sec-j.at)
		}
		pending = queue
		busy := make(map[string]bool)
		for _, r := range active {
			busy[r.node] = true
		}
		m.workerSeconds += len(busy)
	}
	slices.Sort(waits)
	if len(waits) > 0 {
		m.waitP95 = waits[(95*len(waits)+99)/100-1]
	}
	return m
}

func snapshot(workers []scheduler.Worker, active []running, service int) scheduler.Resources {
	var free scheduler.Resources
	for i := range workers {
		w := &workers[i]
		w.Reserved = scheduler.Resources{}
		w.Copies = 0
		for _, r := range active {
			if r.node != w.ID {
				continue
			}
			w.Reserved.CPU += r.need.CPU
			w.Reserved.Memory += r.need.Memory
			if r.service == service {
				w.Copies++
			}
		}
		free.CPU += w.Capacity.CPU - w.Reserved.CPU
		free.Memory += w.Capacity.Memory - w.Reserved.Memory
	}
	return free
}
