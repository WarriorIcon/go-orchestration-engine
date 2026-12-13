// Command fixture starts two independent operator APIs for the GraphQL contract tests.
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
	"github.com/WarriorIcon/go-orchestration-engine/internal/controller"
	"github.com/WarriorIcon/go-orchestration-engine/internal/httpapi"
)

type store struct {
	current atomic.Pointer[cluster.State]
	mu      sync.Mutex
}

func (s *store) Snapshot() *cluster.State { return s.current.Load() }

func (s *store) Update(_ context.Context, change func(*cluster.State) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var next cluster.State
	data, err := json.Marshal(s.Snapshot())
	if err != nil {
		return err
	}
	if err := json.Unmarshal(data, &next); err != nil {
		return err
	}
	if err := change(&next); err != nil {
		return err
	}
	controller.Reconcile(&next, time.Now())
	s.current.Store(&next)
	return nil
}

func main() {
	projects := map[string]map[string]string{}
	for _, project := range []string{"north", "south"} {
		s := new(store)
		s.current.Store(cluster.New(time.Now()))
		token := rand.Text()
		api := httptest.NewServer(httpapi.New(s, token))
		defer api.Close()
		projects[project] = map[string]string{"origin": api.URL, "token": token}
	}
	if err := json.NewEncoder(os.Stdout).Encode(projects); err != nil {
		panic(err)
	}
	// The parent test closes stdin even when an assertion fails.
	_, _ = io.Copy(io.Discard, os.Stdin)
}
