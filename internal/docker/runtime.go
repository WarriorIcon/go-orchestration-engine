// Package docker runs only the two approved fixtures on the local Docker daemon.
package docker

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"strings"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
	"github.com/WarriorIcon/go-orchestration-engine/internal/worker"
)

var (
	runName     = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,62}$`)
	imageID     = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)
	containerID = regexp.MustCompile(`^[a-f0-9]{64}$`)
	errIdentity = errors.New("runtime ownership or identity is ambiguous")
)

type Runtime struct {
	run, node, webImage, dbImage, password string
	exec                                   func(context.Context, ...string) (string, error)
}

func New(runID, node, webImage, dbImage, password string) (*Runtime, error) {
	if !runName.MatchString(runID) || (node != "A" && node != "B" && node != "C") ||
		!imageID.MatchString(webImage) || !imageID.MatchString(dbImage) || password == "" {
		return nil, errors.New("expected run, worker, two immutable image IDs and database credentials")
	}
	r := &Runtime{run: runID, node: node, webImage: webImage, dbImage: dbImage, password: password}
	r.exec = r.command
	return r, nil
}

func (r *Runtime) command(ctx context.Context, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "docker", args...)
	if args[0] == "create" {
		cmd.Env = append(os.Environ(), "POSTGRES_PASSWORD="+r.password)
	}
	// Arguments for the database use --env KEY alone. Suppress CLI output on errors.
	b, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("docker %s: %w", args[0], err)
	}
	return strings.TrimSpace(string(b)), nil
}

func (r *Runtime) approve(d cluster.Assignment) error {
	s := d.Spec
	if d.Node != r.node || d.UID == "" || d.ID == "" || s.CPU < 10 || s.CPU > 2000 || s.Memory < 6 || s.Memory > 2048 {
		return errIdentity
	}
	if s.Kind == cluster.Writer && r.node == "A" && s.Volume == "V1" && s.Revision == "v1" {
		return nil
	}
	if s.Kind == cluster.Web && s.Volume == "" && (s.Revision == "v1" || s.Revision == "v2" || s.Revision == "broken") {
		return nil
	}
	return errIdentity
}

func (r *Runtime) volume() string { return r.run + "-v1" }

func (r *Runtime) name(d cluster.Assignment) string {
	if d.Spec.Kind == cluster.Writer {
		return r.run + "-writer"
	}
	return fmt.Sprintf("%s-web-%.24x", r.run, sha256.Sum256([]byte(d.ID)))
}

func (r *Runtime) labels(d cluster.Assignment) map[string]string {
	return map[string]string{
		"orch.run": r.run, "orch.node": r.node, "orch.uid": d.UID,
		"orch.kind": d.Spec.Kind, "orch.allocation": d.ID, "orch.revision": d.Spec.Revision,
		"orch.volume": d.Spec.Volume,
	}
}

// An existing volume is reusable only by its immutable owner. A first allocation
// must see a new volume, even if an earlier failed initialization left an empty one.
func (r *Runtime) prepare(ctx context.Context, d cluster.Assignment) error {
	if d.Initialize {
		names, err := r.exec(ctx, "volume", "ls", "--format", "{{.Name}}", "--filter", "name="+r.volume())
		if err != nil {
			return err
		}
		for _, name := range strings.Fields(names) {
			if name == r.volume() {
				return errIdentity
			}
		}
		if _, err := r.exec(ctx, "volume", "create", "--label", "orch.run="+r.run, "--label", "orch.node="+r.node,
			"--label", "orch.uid="+d.UID, "--label", "orch.volume=V1", r.volume()); err != nil {
			return err
		}
	}
	b, err := r.exec(ctx, "volume", "inspect", "--format", "{{json .Labels}}", r.volume())
	if err != nil {
		return err
	}
	var labels map[string]string
	if json.Unmarshal([]byte(b), &labels) != nil || labels["orch.run"] != r.run || labels["orch.node"] != r.node ||
		labels["orch.uid"] != d.UID || labels["orch.volume"] != "V1" {
		return errIdentity
	}
	return nil
}

// Keep the ownership marker outside PGDATA so initdb still starts in an empty directory.
const writerBoot = `set -eu
marker=/var/lib/postgresql/data/.orch-volume
if [ "$INITIALIZE" = true ]; then
  test ! -e "$marker" && test ! -e "$PGDATA" || exit 1
  printf '%s\n' "$VOLUME_OWNER" >"$marker"
else
  test -s "$PGDATA/PG_VERSION" && test "$(cat "$marker")" = "$VOLUME_OWNER" || exit 1
fi
exec docker-entrypoint.sh postgres`

func (r *Runtime) Create(ctx context.Context, d cluster.Assignment) (string, error) {
	if err := r.approve(d); err != nil {
		return "", errors.Join(worker.ErrCreateNotSubmitted, err)
	}
	args := []string{"create", "--pull=never", "--restart=no", "--network", r.run + "-workloads", "--name", r.name(d),
		"--cpus", fmt.Sprintf("%.3f", float64(d.Spec.CPU)/1000), "--memory", fmt.Sprintf("%dm", d.Spec.Memory),
		"--pids-limit", "128", "--security-opt", "no-new-privileges"}
	for key, value := range r.labels(d) {
		args = append(args, "--label", key+"="+value)
	}
	if d.Spec.Kind == cluster.Writer {
		if err := r.prepare(ctx, d); err != nil {
			return "", errors.Join(worker.ErrCreateNotSubmitted, err)
		}
		args = append(args, "--publish", "127.0.0.1::5432", "--mount", "type=volume,src="+r.volume()+",dst=/var/lib/postgresql/data",
			"--env", "POSTGRES_PASSWORD", "--env", "PGDATA=/var/lib/postgresql/data/pgdata",
			"--env", fmt.Sprintf("INITIALIZE=%t", d.Initialize), "--env", "VOLUME_OWNER="+r.run+"/"+d.UID+"/V1",
			"--entrypoint", "sh", r.dbImage, "-c", writerBoot)
	} else {
		args = append(args, "--publish", "127.0.0.1::8080", "--read-only", "--cap-drop=ALL",
			"--env", "REVISION="+d.Spec.Revision, "--env", "ALLOCATION_ID="+d.ID, r.webImage)
	}
	id, err := r.exec(ctx, args...)
	if err != nil {
		return "", err
	}
	if !containerID.MatchString(id) {
		return "", errIdentity
	}
	return id, nil
}

func (r *Runtime) Start(ctx context.Context, id string) error {
	if !containerID.MatchString(id) {
		return errIdentity
	}
	_, err := r.exec(ctx, "start", id)
	return err
}

// Remove takes a verified immutable ID. A failed stop never escalates to forced removal.
func (r *Runtime) Remove(ctx context.Context, id string) error {
	if !containerID.MatchString(id) {
		return errIdentity
	}
	if _, err := r.exec(ctx, "stop", "--timeout", "-1", id); err != nil {
		return err
	}
	_, err := r.exec(ctx, "rm", id)
	return err
}
