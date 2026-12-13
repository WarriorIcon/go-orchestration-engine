// These tests show when each placement policy wins and why eligibility always comes first.

package scheduler

import (
	"slices"
	"testing"
)

func TestSpreadPrefersAnotherWorkerButAllowsColocation(t *testing.T) {
	nodes := []Worker{
		{ID: "A", Runtime: "docker", Fresh: false, Capacity: Resources{2000, 2048}},
		{ID: "B", Runtime: "docker", Fresh: true, Capacity: Resources{2000, 2048}, Reserved: Resources{500, 512}, Copies: 1},
		{ID: "C", Runtime: "docker", Fresh: true, Capacity: Resources{2000, 2048}},
	}
	r := Request{Need: Resources{500, 512}, Runtime: "docker"}
	if got, _ := Choose(r, nodes, Spread); got != "C" {
		t.Fatalf("spread chose %q", got)
	}
	nodes[2].Draining = true
	if got, _ := Choose(r, nodes, Spread); got != "B" {
		t.Fatalf("fallback chose %q", got)
	}
}

func FuzzChooseNeverOvercommits(f *testing.F) {
	f.Add(1000, 1024, 1000, 1024)
	f.Add(1, 2, 2147483646, 2147483645)
	f.Fuzz(func(t *testing.T, cpu, memory, usedCPU, usedMemory int) {
		a := Worker{ID: "A", Runtime: "docker", Fresh: true, Capacity: Resources{2147483647, 2147483647}, Reserved: Resources{usedCPU, usedMemory}}
		b := Worker{ID: "B", Runtime: "docker", Fresh: true, Capacity: Resources{2000, 2048}}
		req := Request{Need: Resources{cpu, memory}, Runtime: "docker"}
		for _, policy := range []Policy{FirstFit, Pack, Spread} {
			got, why := Choose(req, []Worker{a, b}, policy)
			reversed, other := Choose(req, []Worker{b, a}, policy)
			if got != reversed || why != other {
				t.Fatal("input order changed placement")
			}
			if got == "" {
				continue
			}
			w := a
			if got == "B" {
				w = b
			}
			if cpu <= 0 || memory <= 0 || w.Reserved.CPU < 0 || w.Reserved.Memory < 0 || cpu > w.Capacity.CPU-w.Reserved.CPU || memory > w.Capacity.Memory-w.Reserved.Memory {
				t.Fatalf("invalid placement %+v onto %+v", req, w)
			}
		}
	})
}

func TestChoose(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		policy               Policy
		usedA, usedB, second Resources
		firstID, secondID    string
	}{
		{"balanced/first", FirstFit, Resources{}, Resources{3000, 6144}, Resources{4000, 8192}, "A", ""},
		{"balanced/pack", Pack, Resources{}, Resources{3000, 6144}, Resources{4000, 8192}, "B", "A"},
		{"memory/first", FirstFit, Resources{1000, 4096}, Resources{3000, 2048}, Resources{1000, 6144}, "A", "B"},
		{"memory/pack", Pack, Resources{1000, 4096}, Resources{3000, 2048}, Resources{1000, 6144}, "B", ""},
		{"tie/pack", Pack, Resources{}, Resources{}, Resources{4000, 8192}, "A", "B"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nodes := []Worker{
				{ID: "B", Runtime: "docker", Fresh: true, Capacity: Resources{4000, 8192}, Reserved: tc.usedB},
				{ID: "A", Runtime: "docker", Fresh: true, Capacity: Resources{4000, 8192}, Reserved: tc.usedA},
			}
			for _, step := range []struct {
				need Resources
				want string
			}{
				{Resources{1000, 2048}, tc.firstID}, {tc.second, tc.secondID},
			} {
				before := slices.Clone(nodes)
				got, _ := Choose(Request{Need: step.need, Runtime: "docker"}, nodes, tc.policy)
				if got != step.want || !slices.Equal(before, nodes) {
					t.Fatalf("Choose(%v, %v) = %q, want %q and unchanged workers", step.need, before, got, step.want)
				}
				for i := range nodes {
					if nodes[i].ID == got {
						nodes[i].Reserved.CPU += step.need.CPU
						nodes[i].Reserved.Memory += step.need.Memory
					}
				}
			}
		})
	}
}

func TestChooseFilters(t *testing.T) {
	for _, tc := range []struct {
		want   Reason
		change func(*Worker)
	}{
		{Stale, func(w *Worker) { w.Fresh = false }},
		{Draining, func(w *Worker) { w.Draining = true }},
		{WrongRuntime, func(w *Worker) { w.Runtime = "vm" }},
		{WrongHome, func(w *Worker) { w.ID = "B" }},
		{InvalidCapacity, func(w *Worker) { w.Capacity.Memory = 0 }},
		{InsufficientCapacity, func(w *Worker) { w.Reserved.CPU = 1 }},
		{InsufficientCapacity, func(w *Worker) { w.Reserved.Memory = 1 }},
	} {
		w := Worker{ID: "A", Runtime: "docker", Fresh: true, Capacity: Resources{500, 512}}
		tc.change(&w)
		got, why := Choose(Request{Need: Resources{500, 512}, Runtime: "docker", Home: "A"}, []Worker{w}, Pack)
		if got != "" || why != tc.want {
			t.Errorf("worker %+v: got (%q, %q), want empty ID and %q", w, got, why, tc.want)
		}
	}
	if _, why := Choose(Request{}, nil, Pack); why != InvalidRequest {
		t.Errorf("invalid request returned %q", why)
	}
}
