// Command sim replays a control-plane partition against the real planner and simulated workers.
package main

import (
	"flag"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
	"github.com/WarriorIcon/go-orchestration-engine/internal/controller"
)

func main() {
	policy := flag.String("policy", "pack", "first, pack or spread")
	seed := flag.Uint64("seed", 1, "worker report ordering")
	compare := flag.Bool("compare", false, "compare all policies on the same synthetic arrival trace")
	flag.Parse()
	if *compare {
		comparePolicies(os.Stdout, *seed)
		return
	}
	if err := run(os.Stdout, *policy, *seed); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(out io.Writer, policy string, seed uint64) error {
	if policy != "pack" && policy != "first" && policy != "spread" {
		return fmt.Errorf("unknown policy %q", policy)
	}
	base := time.Unix(1700000000, 0).UTC()
	s := cluster.New(base.Add(-4 * time.Second))
	s.Workloads["web"] = &cluster.Workload{UID: "web", Name: "web", Generation: 1,
		Spec: cluster.Spec{Kind: cluster.Web, Revision: "v1", Replicas: 2, CPU: 500, Memory: 512, Policy: policy}}
	s.Workloads["db"] = &cluster.Workload{UID: "db", Name: "db", Generation: 1,
		Spec: cluster.Spec{Kind: cluster.Writer, Revision: "v1", Replicas: 1, CPU: 1500, Memory: 1536, Volume: "V1"}}
	s.Volumes["V1"].UID = "db"
	nodes := slices.Sorted(maps.Keys(s.Workers))
	agents := map[string]*agent{}
	for _, id := range nodes {
		s.Workers[id].Session = id
		agents[id] = &agent{successes: make(map[string]int)}
	}
	rng := rand.New(rand.NewPCG(seed, 1))
	fmt.Fprintf(out, "Simulation only   policy=%s   seed=%d\n", policy, seed)
	fmt.Fprintln(out, "A loses control traffic after t=0s. Its simulated processes stay alive.")
	writer := ""
	for sec := -4; sec <= 18; sec += 2 {
		now := base.Add(time.Duration(sec) * time.Second)
		rng.Shuffle(len(nodes), func(i, j int) { nodes[i], nodes[j] = nodes[j], nodes[i] })
		for _, id := range nodes {
			if id == "A" && sec > 0 && sec < 16 {
				continue
			}
			if err := controller.Report(s, agents[id].report(id), now); err != nil {
				return err
			}
		}
		controller.Reconcile(s, now)
		if writer == "" {
			writer = s.Volumes["V1"].Owner
		}
		if writer == "" || writer != s.Volumes["V1"].Owner || s.Workloads["db"].NextAttempt != 1 {
			return fmt.Errorf("t=%ds: writer identity changed", sec)
		}
		for _, id := range nodes {
			if id != "A" || sec <= 0 || sec >= 16 {
				agents[id].plan = controller.Plan(s, id)
			}
		}
		if sec < 0 {
			continue
		}
		if err := check(out, s, now, sec, policy); err != nil {
			return err
		}
	}
	return nil
}

// The disconnected worker keeps its last applied plan. On reconnect it first
// reports the original healthy process, then receives the retirement.
type agent struct {
	plan      cluster.Plan
	sequence  int64
	successes map[string]int
}

func (a *agent) report(id string) cluster.Report {
	a.sequence++
	r := cluster.Report{Node: id, Session: id, Sequence: a.sequence, Applied: a.plan.Version}
	for _, d := range a.plan.Assignments {
		o := cluster.Observation{ID: d.ID, RuntimeID: "fake-" + d.ID, Probe: a.sequence}
		if d.Action == cluster.Stop {
			o.Stopped, o.StopVersion = true, d.StopVersion
		} else {
			a.successes[d.ID]++
			o.Ready = a.successes[d.ID] >= 2
			o.Address = "simulated-" + d.ID
		}
		r.Inventory = append(r.Inventory, o)
	}
	return r
}

func check(out io.Writer, s *cluster.State, now time.Time, sec int, policy string) error {
	var routes []string
	used := make(map[string]int)
	memory := make(map[string]int)
	for _, a := range s.Allocations {
		used[a.Node] += a.Spec.CPU
		memory[a.Node] += a.Spec.Memory
		if used[a.Node] > s.Workers[a.Node].CPU || memory[a.Node] > s.Workers[a.Node].Memory {
			return fmt.Errorf("t=%ds: overcommit on %s", sec, a.Node)
		}
		if a.Routable(now) {
			routes = append(routes, a.Node+"/"+a.ID)
			if sec >= 6 && a.Node == "A" {
				return fmt.Errorf("t=%ds: obsolete route", sec)
			}
		}
	}
	slices.Sort(routes)
	want := 2
	if sec >= 6 && sec < 14 {
		want = 1
	}
	if len(routes) != want {
		return fmt.Errorf("t=%ds: got %v, expected %d targets", sec, routes, want)
	}
	if sec >= 14 {
		target := "B"
		if policy == "spread" {
			target = "C"
		}
		if !slices.Contains(routes, target+"/web-1-3") {
			return fmt.Errorf("unexpected replacement: %v", routes)
		}
	}
	if sec == 18 && (used["A"] != 1500 || s.Workloads["db"].Reason != "Ready") {
		return fmt.Errorf("rejoin did not converge")
	}
	step := map[int]string{0: "healthy", 6: "probe expired", 10: "worker expired", 14: "web restored", 16: "A reports", 18: "stop confirmed"}[sec]
	if step != "" {
		fmt.Fprintf(out, "%2ds  %-15s  routes=%-21s  V1=%s %-25s  A=%dm\n", sec, step, strings.Join(routes, ","), s.Volumes["V1"].Owner, s.Workloads["db"].Reason, used["A"])
	}
	return nil
}
