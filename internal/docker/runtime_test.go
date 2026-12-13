// Verify image, label, mount and loopback identity checks before touching a container.

package docker

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
	"github.com/WarriorIcon/go-orchestration-engine/internal/worker"
)

func fixture(t *testing.T) (*Runtime, cluster.Assignment) {
	t.Helper()
	image := "sha256:" + strings.Repeat("a", 64)
	r, err := New("test", "A", image, image, "example")
	if err != nil {
		t.Fatal(err)
	}
	return r, cluster.Assignment{Node: "A", UID: "database", ID: "db-1", Spec: cluster.Spec{
		Kind: cluster.Writer, Revision: "v1", Volume: "V1", CPU: 500, Memory: 512,
	}}
}

func TestInspectRejectsAmbiguousWriter(t *testing.T) {
	r, d := fixture(t)
	id := strings.Repeat("7", 64)
	mounted := id
	labels := r.labels(d)
	host := "127.0.0.1"
	r.exec = func(_ context.Context, args ...string) (string, error) {
		switch args[0] {
		case "ps":
			if args[len(args)-1] == "volume=test-v1" {
				return mounted, nil
			}
			return id, nil
		case "container":
			b, err := json.Marshal(map[string]any{
				"Id": id, "Name": "/test-writer", "Image": r.dbImage,
				"Config":          map[string]any{"Labels": labels},
				"State":           map[string]any{"Running": true},
				"HostConfig":      map[string]any{"NetworkMode": "test-workloads", "RestartPolicy": map[string]string{"Name": "no"}},
				"Mounts":          []map[string]any{{"Type": "volume", "Name": "test-v1", "Destination": "/var/lib/postgresql/data", "RW": true}},
				"NetworkSettings": map[string]any{"Ports": map[string]any{"5432/tcp": []map[string]string{{"HostIp": host, "HostPort": "12345"}}}},
			})
			return string(b), err
		default:
			t.Fatalf("unexpected runtime change %v", args)
			return "", nil
		}
	}
	if item, err := r.Inspect(t.Context(), d); err != nil || item.Address != "127.0.0.1:12345" {
		t.Fatal(item, err)
	}
	mounted += "\n" + strings.Repeat("8", 64)
	if _, err := r.Inspect(t.Context(), d); err == nil {
		t.Fatal("accepted another volume user")
	}
	mounted = id
	host = "0.0.0.0"
	if _, err := r.Inspect(t.Context(), d); err == nil {
		t.Fatal("accepted public binding")
	}
	host = "127.0.0.1"
	labels["orch.uid"] = "other"
	if _, err := r.Inspect(t.Context(), d); err == nil {
		t.Fatal("accepted wrong UID")
	}
}

func TestVolumeNeverReinitialized(t *testing.T) {
	r, d := fixture(t)
	r.exec = func(_ context.Context, args ...string) (string, error) {
		if args[0] != "volume" {
			t.Fatal("attempted to launch a writer")
		}
		switch args[1] {
		case "inspect":
			return "", errors.New("missing volume")
		case "ls":
			return "test-v1", nil
		default:
			t.Fatal("attempted to recreate volume")
			return "", nil
		}
	}
	if _, err := r.Create(t.Context(), d); !errors.Is(err, worker.ErrCreateNotSubmitted) {
		t.Fatal("replaced absent volume")
	}
	d.Initialize = true
	if _, err := r.Create(t.Context(), d); !errors.Is(err, worker.ErrCreateNotSubmitted) {
		t.Fatal("reinitialized an existing volume")
	}
}

func TestProbeChecksAllocation(t *testing.T) {
	r, d := fixture(t)
	d.Spec.Kind = cluster.Web
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"allocation":"db-1","revision":"v1"}`))
	}))
	defer server.Close()
	instance := worker.Instance{Address: strings.TrimPrefix(server.URL, "http://")}
	if !r.Probe(t.Context(), d, instance) {
		t.Fatal("valid probe failed")
	}
	d.ID = "other"
	if r.Probe(t.Context(), d, instance) {
		t.Fatal("accepted wrong allocation")
	}
}
