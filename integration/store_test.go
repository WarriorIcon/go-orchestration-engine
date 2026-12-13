//go:build integration

// Freeze the disposable metadata database and verify that old routes expire without replacing healthy workers.

package integration

import (
	"context"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
	"github.com/WarriorIcon/go-orchestration-engine/internal/drill"
)

func TestStoreInterruption(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	run := os.Getenv("RUN_ID")
	if !regexp.MustCompile(`^orch-[a-f0-9]{16}$`).MatchString(run) || !strings.Contains(os.Getenv("LAB_DIR"), "/.lab/test-") {
		t.Fatal("expected disposable test run")
	}
	lab, err := drill.Open(t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	if err = lab.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	before, err := lab.State(ctx)
	if err != nil {
		t.Fatal(err)
	}
	b, err := exec.CommandContext(ctx, "docker", "ps", "-q", "--no-trunc", "--filter", "label=com.docker.compose.project="+run,
		"--filter", "label=com.docker.compose.service=store").Output()
	id := strings.TrimSpace(string(b))
	if err != nil || !regexp.MustCompile(`^[0-9a-f]{64}$`).MatchString(id) {
		t.Fatal("requires one test-owned control store")
	}
	if err = exec.CommandContext(ctx, "docker", "pause", id).Run(); err != nil {
		t.Fatal(err)
	}
	paused := true
	defer func() {
		if paused {
			_ = exec.Command("docker", "unpause", id).Run()
		}
	}()
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-time.After(cluster.Expiry + time.Second):
	}
	client := http.Client{Timeout: 3 * time.Second}
	req, err := http.NewRequestWithContext(ctx, "GET", "http://"+os.Getenv("PROXY_ADDR")+"/", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 503 {
		t.Fatalf("expected stale routes to expire, HTTP %d", resp.StatusCode)
	}
	if err = exec.CommandContext(ctx, "docker", "unpause", id).Run(); err != nil {
		t.Fatal(err)
	}
	paused = false
	if err = lab.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	after, err := lab.State(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !after.Started.After(before.Started) {
		t.Fatal("missing recovery observation window")
	}
	for id, a := range before.Allocations {
		if v := after.Allocations[id]; v == nil || v.Observation.RuntimeID != a.Observation.RuntimeID {
			t.Fatalf("controller replaced healthy allocation %s", id)
		}
	}
	if len(before.Allocations) != len(after.Allocations) {
		t.Fatal("unexpected additional allocations")
	}
	t.Log("Store recovered after an 11s pause, stale routes returned 503, all runtime identities preserved")
}
