// Command vmsim replays a lost VM create reply and a stop that races guest boot.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
	"github.com/WarriorIcon/go-orchestration-engine/internal/scheduler"
	"github.com/WarriorIcon/go-orchestration-engine/internal/vm"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	fmt.Println("Simulated provider only. No cloud resources.")
	now := time.Unix(1700000000, 0).UTC()
	a := cluster.Assignment{ID: "web-1-1", UID: "web", Action: cluster.Run, Slot: 1,
		Spec: cluster.Spec{Kind: cluster.Web, Revision: "v1", CPU: 1000, Memory: 1024}}
	target := scheduler.Worker{ID: "guest-pool", Runtime: "vm", Fresh: true, Capacity: scheduler.Resources{CPU: 2000, Memory: 2048}}
	pools := []vm.Pool{{Cluster: "guests", Zone: "west", Shape: "small", Worker: target}}
	r, err := vm.Reserve(a, "guests", "west", "small", pools, now)
	if err != nil {
		return err
	}
	checkpoint, err := json.Marshal(r)
	if err != nil {
		return err
	}
	p := vm.NewSimulator()
	p.LoseNextReply = true
	if !errors.Is(vm.Step(&r, p, now), vm.ErrLostReply) {
		return errors.New("failed to inject reply loss")
	}
	fmt.Printf("Create reply lost for %s. Reloading checkpoint.\n", r.RequestID)
	r = vm.Record{}
	if err := json.Unmarshal(checkpoint, &r); err != nil {
		return err
	}
	for _, step := range []string{"recover", "stop", "late boot", "terminated"} {
		now = now.Add(10 * time.Second)
		switch step {
		case "stop":
			r.Assignment.Action = cluster.Stop
		case "late boot":
			p.Boot(r.RequestID, true)
		case "terminated":
			p.ConfirmTermination(r.RequestID)
		}
		if err := vm.Step(&r, p, now); err != nil {
			return err
		}
		fmt.Printf("%-12s  operation=%s  instance=%q  ready=%t  released=%t\n", step, r.OperationID, r.InstanceID, r.Ready, r.Released)
		if r.Ready || p.Creates != 1 || r.Released != (step == "terminated") {
			return fmt.Errorf("unsafe transition during %s", step)
		}
	}
	return nil
}
