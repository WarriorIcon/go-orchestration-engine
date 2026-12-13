//go:build integration

// Race two full-worker requests for the last empty node, then verify capacity is reusable.

package integration

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/drill"
)

func TestLastWorker(t *testing.T) {
	if !strings.Contains(os.Getenv("LAB_DIR"), "/.lab/test-") {
		t.Fatal("requires isolated stack")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	lab, err := drill.Open(t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	if err = lab.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Timeout: 4 * time.Second}
	write := func(name, match string) error {
		method, expected := "PUT", 201
		body := `{"kind":"web","revision":"v1","cpu":2000,"memory":2048,"replicas":1}`
		if match != "" {
			method, body, expected = "DELETE", "", 200
		}
		req, err := http.NewRequestWithContext(ctx, method, "http://"+os.Getenv("API_ADDR")+"/v1/workloads/"+name, strings.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+os.Getenv("OPERATOR_TOKEN"))
		req.Header.Set("Idempotency-Key", name+"-"+method)
		if match == "" {
			req.Header.Set("If-None-Match", "*")
		} else {
			req.Header.Set("If-Match", match)
		}
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode != expected {
			return fmt.Errorf("%s %s returned %d", method, name, resp.StatusCode)
		}
		return nil
	}
	var wg sync.WaitGroup
	names := []string{"slot-one", "slot-two"}
	for _, name := range names {
		wg.Go(func() {
			if err := write(name, ""); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	s, err := lab.State(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var winner, waiting string
	for _, name := range names {
		w := s.Find(name)
		if w == nil {
			t.Fatal("accepted request missing")
		}
		if strings.HasPrefix(w.Reason, "Pending:") {
			waiting = name
		} else {
			winner = name
		}
	}
	if winner == "" || waiting == "" || len(s.Allocations) != 4 {
		t.Fatal("expected exactly one new reservation")
	}
	remove := func(name string) {
		w := s.Find(name)
		if err := write(name, fmt.Sprintf(`"%s-g%d"`, w.UID, w.Generation)); err != nil {
			t.Fatal(err)
		}
	}
	remove(winner)
	for {
		s, err = lab.State(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(s.Allocations) > 4 {
			t.Fatal("reused capacity before release")
		}
		if s.Find(waiting).Reason == "Serving" {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	remove(waiting)
	if err = lab.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	t.Log("One competing reservation committed, then the waiting service ran after release")
}
