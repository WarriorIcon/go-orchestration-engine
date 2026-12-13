// Verify the safety policies shared by direct operator requests and product scaling.

package httpapi

import (
	"strings"
	"testing"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
)

func TestUnreachableWriterHasUnknownAvailability(t *testing.T) {
	v := status{Spec: cluster.Spec{Kind: cluster.Writer, Replicas: 1}}
	if availability(v) != "Unavailable" {
		t.Fatal("no writer was assigned")
	}
	v.Assignments = []assignment{{ID: "writer", Action: cluster.Run}}
	if availability(v) != "Unknown" {
		t.Fatal("an unverified process may still be accepting writes")
	}
	v.Ready = 1
	if availability(v) != "Available" {
		t.Fatal("expected a fresh writer")
	}
}

func TestScalePreservesPauseAndRetryBudget(t *testing.T) {
	s := cluster.New(time.Now())
	h := New(&memory{s: s}, "test")
	const path = "/v1/workloads/web"
	first := request(h, "PUT", path, "create", "*", webSpec)
	w := s.Find("web")
	retry := time.Now().Add(time.Minute)
	w.Paused, w.Failures, w.RetryAfter = true, 5, retry
	w.WebSlots = map[int]cluster.WebSlot{1: {Failures: 2, RetryAfter: retry}, 2: {Failures: 1}}
	tag := first.Header().Get("ETag")
	for _, count := range []string{"2", "1"} {
		out := request(h, "PATCH", path+"/scale", "scale-"+count, tag, `{"replicas":`+count+`}`)
		if out.Code != 200 || !w.Paused || w.Failures != 5 || !w.RetryAfter.Equal(retry) ||
			w.WebSlots[1].Failures != 2 || !w.WebSlots[1].RetryAfter.Equal(retry) {
			t.Fatalf("scale lost retry state: %+v, %s", w, out.Body)
		}
		tag = out.Header().Get("ETag")
	}
	if _, ok := w.WebSlots[2]; ok {
		t.Fatal("retained a scaled-down slot")
	}
	out := request(h, "PUT", path, "retry", tag, webSpec)
	if out.Code != 200 || w.Paused || w.Failures != 0 || !w.RetryAfter.IsZero() ||
		w.WebSlots[1].Failures != 0 || !w.WebSlots[1].RetryAfter.IsZero() {
		t.Fatalf("explicit retry failed: %+v", w)
	}
}

func TestAmbiguousReplicaCountsNeverChangeDemand(t *testing.T) {
	s := cluster.New(time.Now())
	h := New(&memory{s: s}, "test")
	const path = "/v1/workloads/web"
	tag := request(h, "PUT", path, "new", "*", webSpec).Header().Get("ETag")
	for _, key := range []string{"replicas", "Replicas", `repl\u0069cas`} {
		for _, method := range []string{"PUT", "PATCH"} {
			url, body := path, webSpec
			if method == "PATCH" {
				url += "/scale"
				body = `{"replicas":2}`
			}
			body = strings.TrimSuffix(body, "}") + `,"` + key + `":0}`
			if out := request(h, method, url, "dup", tag, body); out.Code != 400 {
				t.Fatalf("accepted %s %s: %s", method, body, out.Body)
			}
		}
	}
	if w := s.Find("web"); w.Generation != 1 || w.Spec.Replicas != 2 {
		t.Fatal("invalid edit changed demand")
	}
}

func TestWriterResizeCannotInvalidatePendingStop(t *testing.T) {
	s := cluster.New(time.Now())
	h := New(&memory{s: s}, "test")
	const path = "/v1/workloads/db"
	const spec = `{"kind":"writer","revision":"v1","cpu":1500,"memory":1536,"volume":"V1","replicas":1}`
	tag := request(h, "PUT", path, "new", "*", spec).Header().Get("ETag")
	s.Volumes["V1"].Owner = "one"
	a := &cluster.Allocation{Assignment: cluster.Assignment{ID: "one", Action: cluster.Stop}}
	s.Allocations["one"] = a
	for _, old := range []string{"1500", "1536"} {
		if out := request(h, "PUT", path, "resize-"+old, tag, strings.Replace(spec, old, "1600", 1)); out.Code != 409 {
			t.Fatal("accepted resize during stop")
		}
	}
	a.Action = cluster.Run
	if out := request(h, "PUT", path, "resize-live", tag, strings.Replace(spec, "1500", "1600", 1)); out.Code != 200 {
		t.Fatalf("live resize failed: %s", out.Body)
	}
}

func TestStatusAndDashboardExpireWhileLastDecisionStaysVisible(t *testing.T) {
	now := time.Now()
	s := cluster.New(now.Add(-time.Minute))
	s.Workers["A"].LastSeen = now
	s.Workers["A"].Sequence = 1
	s.Workers["A"].Session = "session"
	w := &cluster.Workload{UID: "u", Name: "web", Spec: cluster.Spec{Kind: cluster.Web, Replicas: 1}, Reason: "Serving"}
	s.Workloads[w.UID] = w
	a := &cluster.Allocation{
		Assignment:  cluster.Assignment{UID: w.UID, Node: "A", ID: "one", Spec: w.Spec, Action: cluster.Run},
		Observation: cluster.Observation{Ready: true, RuntimeID: "runtime", Address: "127.0.0.1:1234", ID: "one"},
		Selected:    true, Fresh: now, HoldCPU: 1234, HoldMemory: 1620,
	}
	s.Allocations[a.ID] = a
	if v := statusOf(s, w, now); v.Availability != "Available" {
		t.Fatal(v)
	}
	w.Spec.Replicas = 2
	if v := statusOf(s, w, now); v.Availability != "Degraded" {
		t.Fatal(v)
	}
	a.Fresh = now.Add(-cluster.ProbeTTL)
	if v := statusOf(s, w, now); v.Availability != "Unavailable" || v.Reason != "Serving" || v.Serving != 0 {
		t.Fatal(v)
	}
	html := request(New(&memory{s: s}, "test"), "GET", "/", "", "", "").Body.String()
	for _, expected := range []string{"Unavailable", "Serving", "1234 / 2000m", "1620 / 2048 MiB"} {
		if !strings.Contains(html, expected) {
			t.Errorf("dashboard omitted %s", expected)
		}
	}
}
