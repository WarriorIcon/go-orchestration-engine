// Package drill drives the demo using the operator API, the HTTP proxy and an independent SQL client.
package drill

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
	"github.com/WarriorIcon/go-orchestration-engine/internal/edge"
)

type Lab struct {
	api, proxy, token, dir, password string
	http                             *http.Client
	Log                              func(string, ...any)
}

func Open(log func(string, ...any)) (*Lab, error) {
	lab := &Lab{api: os.Getenv("API_ADDR"), proxy: os.Getenv("PROXY_ADDR"), token: os.Getenv("OPERATOR_TOKEN"), dir: os.Getenv("LAB_DIR"), password: os.Getenv("WRITER_PASSWORD"), Log: log,
		http: &http.Client{Timeout: 2 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
	}
	if lab.api == "" || lab.proxy == "" || lab.token == "" || lab.dir == "" || lab.password == "" {
		return nil, errors.New("missing lab configuration")
	}
	lab.api = "http://" + lab.api
	lab.proxy = "http://" + lab.proxy
	return lab, nil
}

func (l *Lab) State(ctx context.Context) (*cluster.State, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", l.api+"/v1/cluster", nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+l.token)
	resp, err := l.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("read cluster: %d", resp.StatusCode)
	}
	var s cluster.State
	if err = json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(&s); err != nil {
		return nil, err
	}
	// The public snapshot omits credentials. A positive sequence indicates registration.
	for _, w := range s.Workers {
		if w.Sequence > 0 {
			w.Session = "registered"
		}
	}
	return &s, nil
}

func (l *Lab) put(ctx context.Context, name string, spec cluster.Spec, old *cluster.Workload) error {
	return l.putWithKey(ctx, name, spec, old, rand.Text())
}

func (l *Lab) putWithKey(ctx context.Context, name string, spec cluster.Spec, old *cluster.Workload, key string) error {
	body, err := json.Marshal(spec)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, "PUT", l.api+"/v1/workloads/"+name, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+l.token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)
	if old == nil {
		req.Header.Set("If-None-Match", "*")
	} else {
		req.Header.Set("If-Match", fmt.Sprintf(`"%s-g%d"`, old.UID, old.Generation))
	}
	resp, err := l.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 && resp.StatusCode != 201 {
		return fmt.Errorf("update %s: HTTP %d", name, resp.StatusCode)
	}
	return nil
}

func (l *Lab) wait(ctx context.Context, what string, ok func(*cluster.State) bool) (*cluster.State, error) {
	return l.waitFor(ctx, 60*time.Second, what, ok)
}

func (l *Lab) waitFor(ctx context.Context, d time.Duration, what string, ok func(*cluster.State) bool) (*cluster.State, error) {
	ctx, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	var reason string
	for {
		s, err := l.State(ctx)
		if err != nil {
			return nil, err
		}
		if ok(s) {
			return s, nil
		}
		reason = ""
		for _, w := range s.Workloads {
			if !w.Deleted {
				reason += fmt.Sprintf(" %s=%s", w.Name, w.Reason)
			}
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("waiting for %s (%s): %w", what, reason, ctx.Err())
		case <-time.After(300 * time.Millisecond):
		}
	}
}

func fresh(s *cluster.State) bool {
	for _, w := range s.Workers {
		if w.Sequence == 0 || w.LastSeen.Before(s.Started) || time.Since(w.LastSeen) >= cluster.Expiry {
			return false
		}
	}
	return len(s.Workers) == 3
}

func writer(s *cluster.State) *cluster.Allocation {
	v := s.Volumes["V1"]
	if v == nil {
		return nil
	}
	a := s.Allocations[v.Owner]
	if a == nil || a.Action != cluster.Run || a.Node != "A" || a.UID != v.UID || !a.Observation.Ready || a.Observation.RuntimeID == "" || time.Since(a.Fresh) >= cluster.ProbeTTL {
		return nil
	}
	return a
}

func routes(s *cluster.State) map[string]string {
	out := map[string]string{}
	now := time.Now()
	if w := s.Find("web"); w != nil {
		for id, a := range s.Allocations {
			if a.UID == w.UID && edge.Routable(s, a, now) {
				out[id] = a.Node
			}
		}
	}
	return out
}

func settled(s *cluster.State) bool {
	if !fresh(s) || writer(s) == nil || len(routes(s)) != 2 {
		return false
	}
	for _, a := range s.Allocations {
		if a.Action == cluster.Stop || !a.Draining.IsZero() {
			return false
		}
	}
	return true
}

func (l *Lab) Seed(ctx context.Context) error {
	s, err := l.wait(ctx, "three workers", fresh)
	if err != nil {
		return err
	}
	if len(s.Workloads) == 0 {
		if err = l.put(ctx, "db", cluster.Spec{Kind: "writer", Revision: "v1", Replicas: 1, CPU: 1500, Memory: 1536, Volume: "V1"}, nil); err != nil {
			return err
		}
	} else {
		web, db := s.Find("web"), s.Find("db")
		if db == nil || db.Spec.Replicas != 1 {
			return nil
		}
		if web != nil {
			if web.Spec.Replicas == 2 && !web.Paused && web.Spec.Revision != "broken" {
				return l.Wait(ctx)
			}
			return nil
		}
		// Only repair the interrupted first seed. Never recreate a deleted workload.
		if len(s.Workloads) != 1 || db.Generation != 1 {
			return nil
		}
	}
	if _, err = l.wait(ctx, "writable PostgreSQL", func(s *cluster.State) bool { return writer(s) != nil }); err != nil {
		return err
	}
	if err = l.put(ctx, "web", cluster.Spec{Kind: "web", Revision: "v1", Replicas: 2, CPU: 500, Memory: 512, Policy: "pack"}, nil); err != nil {
		return err
	}
	return l.Wait(ctx)
}

func (l *Lab) Wait(ctx context.Context) error {
	_, err := l.wait(ctx, "two ready web copies and a writer", settled)
	return err
}

func (l *Lab) Drain(ctx context.Context) error {
	_, err := l.wait(ctx, "certified stops", func(s *cluster.State) bool {
		if len(s.Allocations) != 0 {
			return false
		}
		for _, w := range s.Workloads {
			if !w.Deleted && w.Reason != "Suspended" {
				return false
			}
		}
		return true
	})
	return err
}

func (l *Lab) Status(ctx context.Context) error {
	s, err := l.State(ctx)
	if err != nil {
		return err
	}
	l.Log("Dashboard %s/   Echo %s/   User operator, password in .lab/demo/config (OPERATOR_TOKEN)", l.api, l.proxy)
	for _, name := range []string{"db", "web"} {
		if w := s.Find(name); w != nil {
			l.Log("%s generation %d, desired %d, last decision %s", name, w.Generation, w.Spec.Replicas, w.Reason)
		}
	}
	return nil
}

func (l *Lab) echo(ctx context.Context) (id, revision string, err error) {
	req, err := http.NewRequestWithContext(ctx, "GET", l.proxy+"/", nil)
	if err != nil {
		return "", "", err
	}
	resp, err := l.http.Do(req)
	if err != nil {
		return "", "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return "", "", fmt.Errorf("proxy HTTP %d", resp.StatusCode)
	}
	var got struct{ Allocation, Revision string }
	if err = json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&got); err != nil {
		return "", "", err
	}
	if got.Allocation == "" || got.Allocation != resp.Header.Get("X-Allocation-ID") || got.Revision != resp.Header.Get("X-Revision") {
		return "", "", errors.New("dispatch and echo identities differ")
	}
	return got.Allocation, got.Revision, nil
}
