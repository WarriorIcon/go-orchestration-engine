// Package postgres commits a cluster transition before publishing its read-only snapshot.
package postgres

import (
	"context"
	"crypto/rand"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
	_ "github.com/lib/pq"
)

//go:embed schema.sql
var schema string

// ErrSuperseded means a later controller owns this database.
var ErrSuperseded = errors.New("another controller took ownership")

type Store struct {
	db         *sql.DB
	term       string
	write      chan struct{}
	current    atomic.Pointer[cluster.State]
	lastCommit time.Time // protected by write
}

func Open(ctx context.Context, dsn string) (*Store, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(2)
	st := &Store{db: db, term: rand.Text(), write: make(chan struct{}, 1)}
	if err := st.bootstrap(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return st, nil
}

func (s *Store) bootstrap(ctx context.Context) error {
	if _, err := s.db.ExecContext(ctx, schema); err != nil {
		return err
	}
	b, err := json.Marshal(cluster.New(time.Now().UTC()))
	if err != nil {
		return err
	}
	// Claim a fresh controller term without replacing durable allocations.
	_, err = s.db.ExecContext(ctx, `INSERT INTO cluster_state(term,state) VALUES ($1,$2)
 ON CONFLICT (singleton) DO UPDATE SET term=EXCLUDED.term`, s.term, string(b))
	if err != nil {
		return err
	}
	return s.Transact(ctx, func(*cluster.State) error { return nil })
}

// A stalled control store can make every healthy worker look lost at once.
// Give agents a new observation window without changing durable ownership.
func beginWindow(state *cluster.State, now time.Time, reason string) {
	state.Started = now.UTC()
	for _, n := range state.Workers {
		n.LastSeen = time.Time{}
	}
	for _, a := range state.Allocations {
		a.Fresh = time.Time{}
		a.Observation.Ready = false
		if !a.Draining.IsZero() {
			a.Draining = state.Started
		}
	}
	state.Record(state.Started, "", reason, "waiting for fresh inventory", "")
}

func (s *Store) Close() error { return s.db.Close() }

// Snapshot returns immutable data. Only a successful commit updates it.
func (s *Store) Snapshot() *cluster.State { return s.current.Load() }

// Transact serializes writers through publication, including after connection loss.
// Reread the row even after a failed commit because its outcome may be unknown.
func (s *Store) Transact(ctx context.Context, apply func(*cluster.State) error) error {
	select {
	case s.write <- struct{}{}:
		defer func() { <-s.write }()
	case <-ctx.Done():
		return ctx.Err()
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var data []byte
	err = tx.QueryRowContext(ctx, "SELECT state FROM cluster_state WHERE singleton AND term=$1 FOR UPDATE", s.term).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrSuperseded
	}
	if err != nil {
		return err
	}
	var next cluster.State
	if err = json.Unmarshal(data, &next); err != nil {
		return fmt.Errorf("decode cluster: %w", err)
	}
	if s.lastCommit.IsZero() {
		beginWindow(&next, time.Now(), "restart")
	} else if time.Since(s.lastCommit) >= cluster.ProbeTTL {
		beginWindow(&next, time.Now(), "resync")
	}
	if err = apply(&next); err != nil {
		return err
	}
	data, err = json.Marshal(&next)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE cluster_state SET state=$1 WHERE singleton", string(data)); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	s.lastCommit = time.Now()
	s.current.Store(&next)
	return nil
}
