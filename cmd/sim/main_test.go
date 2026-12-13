// These tests verify seeded replay, outage recovery and complete accounting of synthetic jobs.

package main

import (
	"bytes"
	"fmt"
	"io"
	"testing"

	"github.com/WarriorIcon/go-orchestration-engine/internal/scheduler"
)

func TestPartition(t *testing.T) {
	for _, policy := range []string{"first", "pack", "spread"} {
		for seed := range uint64(20) {
			if err := run(io.Discard, policy, seed); err != nil {
				t.Fatalf("-policy %s -seed %d: %v", policy, seed, err)
			}
		}
	}
}

func TestReplay(t *testing.T) {
	var a, b bytes.Buffer
	comparePolicies(&a, 42)
	comparePolicies(&b, 42)
	if a.String() != b.String() {
		t.Fatal("seeded policy report changed")
	}
	jobs := trace(42)
	for _, p := range []scheduler.Policy{scheduler.FirstFit, scheduler.Pack, scheduler.Spread} {
		m := replay(jobs, p)
		if m.completed+m.expired != len(jobs) || m.first > m.completed || m.waitP95 > 4 || m.workerSeconds == 0 {
			t.Fatalf("%s dropped a job or violated its queue deadline: %+v", p, m)
		}
	}
}

func BenchmarkChoose(b *testing.B) {
	for _, count := range []int{100, 1000, 10000} {
		workers := make([]scheduler.Worker, count)
		for i := range workers {
			workers[i] = scheduler.Worker{ID: fmt.Sprint(i), Runtime: "docker", Fresh: true, Capacity: scheduler.Resources{CPU: 4000, Memory: 8192}}
		}
		req := scheduler.Request{Runtime: "docker", Need: scheduler.Resources{CPU: 1000, Memory: 1024}}
		for _, policy := range []scheduler.Policy{scheduler.FirstFit, scheduler.Pack, scheduler.Spread} {
			b.Run(fmt.Sprintf("%s/%d", policy, count), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					scheduler.Choose(req, workers, policy)
				}
			})
		}
	}
}
