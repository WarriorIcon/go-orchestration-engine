//go:build integration

// Package integration checks observed HTTP traffic, Docker event order and SQL durability in an isolated stack.
package integration

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/drill"
)

func TestEngine(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	lab, err := drill.Open(t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	run := os.Getenv("RUN_ID")
	if run == "" || !strings.Contains(os.Getenv("LAB_DIR"), "/.lab/test-") {
		t.Fatal("requires make test disposable environment")
	}
	before, err := lab.State(ctx)
	if err != nil {
		t.Fatal(err)
	}
	old := before.Allocations[before.Volumes["V1"].Owner].Observation.RuntimeID
	since := time.Now().UTC().Format(time.RFC3339Nano)
	if err = lab.Demo(ctx); err != nil {
		t.Fatal(err)
	}
	after, err := lab.State(ctx)
	if err != nil {
		t.Fatal(err)
	}
	next := after.Allocations[after.Volumes["V1"].Owner].Observation.RuntimeID
	// A missing event is a failed assertion, never evidence that no writer overlapped.
	events, err := exec.CommandContext(ctx, "docker", "events", "--since", since, "--until", time.Now().UTC().Format(time.RFC3339Nano),
		"--filter", "type=container", "--filter", "label=orch.run="+run, "--filter", "label=orch.kind=writer",
		"--filter", "event=die", "--filter", "event=start", "--format", "{{.Action}} {{.Actor.ID}}").Output()
	if err != nil {
		t.Fatal(err)
	}
	want := "die " + old + "\nstart " + next
	if old == next || strings.TrimSpace(string(events)) != want {
		t.Fatalf("expected old exit then sole new start, observed %q", events)
	}
	t.Log("Docker events confirm old writer exit before one replacement start")
	if err = lab.Rollout(ctx); err != nil {
		t.Fatal(err)
	}
}

// Exercise one committed operator mutation despite concurrent identical deliveries.
func TestConcurrentDelivery(t *testing.T) {
	client := &http.Client{Timeout: 5 * time.Second}
	url := "http://" + os.Getenv("API_ADDR") + "/v1/workloads/retry"
	if !strings.Contains(os.Getenv("LAB_DIR"), "/.lab/test-") {
		t.Fatal("requires isolated stack")
	}
	send := func(n int) (string, error) {
		payload := fmt.Sprintf(`{"kind":"web","revision":"v1","replicas":%d,"cpu":100,"memory":128}`, n)
		req, err := http.NewRequestWithContext(t.Context(), "PUT", url, bytes.NewBufferString(payload))
		if err != nil {
			return "", err
		}
		req.Header.Set("Authorization", "Bearer "+os.Getenv("OPERATOR_TOKEN"))
		req.Header.Set("If-None-Match", "*")
		req.Header.Set("Idempotency-Key", "commit-once")
		resp, err := client.Do(req)
		if err != nil {
			return "", err
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%d %s", resp.StatusCode, b), nil
	}
	replies := make(chan string, 8)
	var wg sync.WaitGroup
	for range cap(replies) {
		wg.Go(func() {
			v, err := send(0)
			if err != nil {
				t.Error(err)
				return
			}
			replies <- v
		})
	}
	wg.Wait()
	close(replies)
	first := ""
	for v := range replies {
		if first == "" {
			first = v
		}
		if !strings.HasPrefix(v, "201 ") || first != v {
			t.Fatal("conflicting receipt for identical request")
		}
	}
	if v, err := send(1); err != nil || !strings.HasPrefix(v, "409 ") {
		t.Fatalf("key reuse: %v %s", err, v)
	}
}
