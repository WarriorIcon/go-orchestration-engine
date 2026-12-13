// Match each observed container to its reservation and verify the actual mounted volume.

package docker

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
	"github.com/WarriorIcon/go-orchestration-engine/internal/worker"
)

type inspection struct {
	ID, Name, Image string
	Config          struct{ Labels map[string]string }
	State           struct {
		Running bool
		Status  string
	}
	Mounts []struct {
		Type, Name, Destination string
		RW                      bool
	}
	HostConfig struct {
		Privileged    bool
		NetworkMode   string
		RestartPolicy struct{ Name string }
	}
	NetworkSettings struct {
		Ports map[string][]struct{ HostIP, HostPort string }
	}
}

func (r *Runtime) Inspect(ctx context.Context, d cluster.Assignment) (worker.Instance, error) {
	var empty worker.Instance
	if err := r.approve(d); err != nil {
		return empty, err
	}
	id, err := r.exec(ctx, "ps", "-aq", "--no-trunc", "--filter", "label=orch.run="+r.run, "--filter", "label=orch.allocation="+d.ID)
	if err != nil {
		return empty, err
	}
	if d.Spec.Kind == cluster.Writer {
		// Do not restrict this query to our labels. An unexpected mount is a conflict.
		mounted, err := r.exec(ctx, "ps", "-aq", "--no-trunc", "--filter", "volume="+r.volume())
		if err != nil {
			return empty, err
		}
		if mounted != id {
			return empty, errIdentity
		}
	}
	if id == "" {
		return empty, nil
	}
	if !containerID.MatchString(id) {
		return empty, errIdentity
	}
	body, err := r.exec(ctx, "container", "inspect", "--format", "{{json .}}", id)
	if err != nil {
		return empty, err
	}
	var c inspection
	if json.Unmarshal([]byte(body), &c) != nil || c.ID != id || strings.TrimPrefix(c.Name, "/") != r.name(d) ||
		c.HostConfig.Privileged || c.HostConfig.NetworkMode != r.run+"-workloads" || c.HostConfig.RestartPolicy.Name != "no" {
		return empty, errIdentity
	}
	for k, v := range r.labels(d) {
		if c.Config.Labels[k] != v {
			return empty, errIdentity
		}
	}
	port := "8080/tcp"
	if d.Spec.Kind == cluster.Writer {
		port = "5432/tcp"
		if c.Image != r.dbImage || len(c.Mounts) != 1 {
			return empty, errIdentity
		}
		m := c.Mounts[0]
		if m.Type != "volume" || m.Name != r.volume() || m.Destination != "/var/lib/postgresql/data" || !m.RW {
			return empty, errIdentity
		}
	} else if c.Image != r.webImage || len(c.Mounts) != 0 {
		return empty, errIdentity
	}
	instance := worker.Instance{ID: id, Running: c.State.Running, Created: c.State.Status == "created"}
	if instance.Running {
		bindings := c.NetworkSettings.Ports[port]
		if len(bindings) != 1 || bindings[0].HostIP != "127.0.0.1" {
			return empty, errIdentity
		}
		n, err := strconv.Atoi(bindings[0].HostPort)
		if err != nil || n < 1 || n > 65535 {
			return empty, errIdentity
		}
		instance.Address = "127.0.0.1:" + bindings[0].HostPort
	}
	return instance, nil
}
