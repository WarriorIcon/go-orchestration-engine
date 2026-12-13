// Exercise a partition without stopping the original writer, then verify data after replacement.

package drill

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
	_ "github.com/lib/pq"
)

func (l *Lab) marker(ctx context.Context, a *cluster.Allocation, value string, write bool) error {
	if a == nil {
		return errors.New("no known writer")
	}
	u := url.URL{Scheme: "postgres", Host: a.Observation.Address, User: url.UserPassword("postgres", l.password), Path: "/postgres", RawQuery: "sslmode=disable&connect_timeout=2"}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	db, err := sql.Open("postgres", u.String())
	if err != nil {
		return err
	}
	defer db.Close()
	if write {
		if _, err = db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS markers (id text PRIMARY KEY)"); err != nil {
			return err
		}
		if _, err = db.ExecContext(ctx, "INSERT INTO markers VALUES($1)", value); err != nil {
			return err
		}
	}
	var found bool
	if err = db.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM markers WHERE id=$1)", value).Scan(&found); err != nil {
		return err
	}
	if !found {
		return errors.New("committed marker missing")
	}
	return nil
}

func (l *Lab) baseline(ctx context.Context) (*cluster.State, error) {
	s, err := l.State(ctx)
	if err != nil {
		return nil, err
	}
	web, db := s.Find("web"), s.Find("db")
	if web == nil || db == nil || web.Spec.Replicas != 2 || web.Spec.CPU != 500 || web.Spec.Memory != 512 ||
		web.Spec.Policy != "pack" || web.Paused || web.Spec.Revision == "broken" || db.Spec.Replicas != 1 || db.Spec.CPU != 1500 || db.Spec.Memory != 1536 {
		return nil, errors.New("demo requires the default web and db budgets, counts and packing policy")
	}
	for _, w := range s.Workloads {
		if !w.Deleted && w.Spec.Replicas > 0 && w.Name != "web" && w.Name != "db" {
			return nil, errors.New("demo requires only the two seeded services")
		}
	}
	s, err = l.wait(ctx, "healthy baseline", settled)
	if err != nil {
		return nil, err
	}
	correct := func(st *cluster.State) bool {
		if !settled(st) || len(st.Allocations) != 3 {
			return false
		}
		nodes := map[string]int{}
		for _, node := range routes(st) {
			nodes[node]++
		}
		return nodes["A"] == 1 && nodes["B"] == 1
	}
	if correct(s) {
		return s, nil
	}
	l.Log("Resetting the demo web placement before another independent trial")
	off := web.Spec
	off.Replicas = 0
	if err = l.put(ctx, "web", off, web); err != nil {
		return nil, err
	}
	s, err = l.wait(ctx, "web reservations released", func(s *cluster.State) bool { return len(s.Allocations) == 1 && writer(s) != nil })
	if err != nil {
		return nil, err
	}
	stopped := s.Find("web")
	if stopped == nil || stopped.UID != web.UID || stopped.Generation != web.Generation+1 {
		return nil, errors.New("web changed during reset")
	}
	if err = l.put(ctx, "web", web.Spec, stopped); err != nil {
		return nil, err
	}
	return l.wait(ctx, "web on A and B", correct)
}

func (l *Lab) Demo(ctx context.Context) error {
	s, err := l.baseline(ctx)
	if err != nil {
		return err
	}
	db := s.Find("db")
	original := writer(s)
	row := rand.Text()
	if err = l.marker(ctx, original, row+"-before", true); err != nil {
		return err
	}
	l.Log("Baseline · web on A and B, PostgreSQL %s on A, V1 confirmed", original.ID)
	if err = l.partition(ctx, s, original, row); err != nil {
		return err
	}
	s, err = l.wait(ctx, "adoption of original writer", func(st *cluster.State) bool {
		return settled(st) && writer(st).ID == original.ID && writer(st).Observation.RuntimeID == original.Observation.RuntimeID
	})
	if err != nil {
		return err
	}
	if err = l.marker(ctx, writer(s), row, false); err != nil {
		return err
	}
	l.Log("Rejoined · same writer runtime, retired old web copy")
	off := db.Spec
	off.Replicas = 0
	if err = l.put(ctx, "db", off, db); err != nil {
		return err
	}
	s, err = l.wait(ctx, "confirmed writer exit", func(st *cluster.State) bool {
		return st.Volumes["V1"].Owner == "" && st.Allocations[original.ID] == nil
	})
	if err != nil {
		return err
	}
	stopped := s.Find("db")
	if stopped == nil || stopped.UID != db.UID || stopped.Generation != db.Generation+1 {
		return errors.New("db changed during restart")
	}
	if err = l.put(ctx, "db", db.Spec, stopped); err != nil {
		return err
	}
	s, err = l.wait(ctx, "new writer on retained V1", settled)
	if err != nil {
		return err
	}
	current := writer(s)
	if current.ID == original.ID || current.Observation.RuntimeID == original.Observation.RuntimeID {
		return errors.New("planned restart did not replace the runtime")
	}
	for _, v := range []string{row + "-before", row} {
		if err = l.marker(ctx, current, v, false); err != nil {
			return err
		}
	}
	if err = os.WriteFile(filepath.Join(l.dir, "last-marker"), []byte(row), 0600); err != nil {
		return err
	}
	l.Log("Restarted · new writer %s read both committed markers from V1", current.ID)
	return nil
}

func (l *Lab) partition(ctx context.Context, s *cluster.State, original *cluster.Allocation, row string) (result error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	var old, survivor string
	for id, node := range routes(s) {
		if node == "A" {
			old = id
		} else {
			survivor = id
		}
	}
	file := filepath.Join(l.dir, "A", "partition")
	f, err := os.OpenFile(file, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	f.Close()
	defer func() { result = errors.Join(result, os.Remove(file)) }()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	var wrote bool
	var replacement string
	var calls, failures int
	seen := map[string]bool{}
	for {
		select {
		case <-ctx.Done():
			return fmt.Errorf("recovery timeout after %d requests: %w", calls, ctx.Err())
		case <-tick.C:
		}
		if calls%3 == 0 {
			s, err = l.State(ctx)
			if err != nil {
				return err
			}
			if s.Volumes["V1"].Owner != original.ID || s.Allocations[original.ID] == nil || s.Allocations[original.ID].Action != cluster.Run {
				return errors.New("writer owner changed during partition")
			}
			for _, a := range s.Allocations {
				if a.Spec.Kind == cluster.Writer && a.ID != original.ID {
					return errors.New("second writer attempted")
				}
			}
			db := s.Find("db")
			if db == nil {
				return errors.New("db deleted during partition")
			}
			if !wrote && strings.HasPrefix(db.Reason, "Blocked:WriterUnreachable") {
				if err = l.marker(ctx, original, row, true); err != nil {
					return err
				}
				l.Log("Partition · A expired, original writer still committed SQL, replacement blocked")
				wrote = true
			}
			if wrote {
				for id, node := range routes(s) {
					if id != survivor && id != old && node == "B" {
						replacement = id
					}
				}
			}
		}
		calls++
		started := time.Now()
		id, _, err := l.echo(ctx)
		if err != nil {
			failures++
			continue
		}
		if a := s.Allocations[old]; id == old && (a == nil || !a.Selected || started.Sub(a.Fresh) >= cluster.ProbeTTL) {
			return errors.New("superseded replica received traffic")
		}
		if replacement != "" {
			seen[id] = true
			if seen[survivor] && seen[replacement] {
				l.Log("Recovery · %s since last Sync, two distinct targets on B, %d requests, %d failures", time.Since(s.Workers["A"].LastSeen).Round(time.Millisecond), calls, failures)
				if failures != 0 {
					return errors.New("web traffic interrupted during worker partition")
				}
				return nil
			}
		}
	}
}

func (l *Lab) Verify(ctx context.Context) error {
	s, err := l.wait(ctx, "healthy cluster", settled)
	if err != nil {
		return err
	}
	value, err := os.ReadFile(filepath.Join(l.dir, "last-marker"))
	if err != nil {
		return err
	}
	if err = l.marker(ctx, writer(s), string(value), false); err != nil {
		return err
	}
	l.Log("Controller recovered · latest marker intact")
	return nil
}
