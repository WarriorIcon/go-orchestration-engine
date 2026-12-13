// Probe HTTP identity or a real SQL query through the loopback port published by Docker.

package docker

import (
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"net/http"
	"net/url"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
	"github.com/WarriorIcon/go-orchestration-engine/internal/worker"
	_ "github.com/lib/pq"
)

var client = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

func (r *Runtime) Probe(ctx context.Context, d cluster.Assignment, instance worker.Instance) bool {
	if d.Spec.Kind == cluster.Writer {
		u := url.URL{Scheme: "postgres", Host: instance.Address, Path: "/postgres", User: url.UserPassword("postgres", r.password), RawQuery: "sslmode=disable&connect_timeout=1"}
		db, err := sql.Open("postgres", u.String())
		if err != nil {
			return false
		}
		defer db.Close()
		var writable bool
		return db.QueryRowContext(ctx, "SELECT NOT pg_is_in_recovery()").Scan(&writable) == nil && writable
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+instance.Address+"/ready", nil)
	if err != nil {
		return false
	}
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	var got struct{ Allocation, Revision string }
	return resp.StatusCode == http.StatusOK && json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&got) == nil &&
		got.Allocation == d.ID && got.Revision == d.Spec.Revision
}
