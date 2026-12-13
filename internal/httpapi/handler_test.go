// Exercise operator authentication, conditional edits and identity-preserving retries.

package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
)

type memory struct {
	s  *cluster.State
	mu sync.Mutex
}

func (m *memory) Snapshot() *cluster.State { return m.s }
func (m *memory) Update(_ context.Context, change func(*cluster.State) error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return change(m.s)
}

const webSpec = `{"kind":"web","revision":"v1","cpu":500,"memory":512,"replicas":2}`

func TestScaleReplayDoesNotRestoreOldRevision(t *testing.T) {
	s := cluster.New(time.Now())
	h := New(&memory{s: s}, "test")
	const path = "/v1/workloads/web"
	first := request(h, "PUT", path, "new", "*", webSpec).Header().Get("ETag")
	patch := func(key, body string) *httptest.ResponseRecorder {
		return request(h, "PATCH", path+"/scale", key, first, body)
	}
	const scale = `{"replicas":1}`
	if patch("bad", `{"replicas":1,"revision":"v2"}`).Code != 400 {
		t.Fatal("patch accepted extra fields")
	}
	accepted := patch("retry", scale)
	if accepted.Code != 200 || s.Find("web").Spec.Replicas != 1 || patch("stale", scale).Code != 412 {
		t.Fatal("incorrect conditional scale")
	}
	if got := request(h, "PUT", path, "roll", accepted.Header().Get("ETag"), strings.Replace(webSpec, "v1", "v2", 1)); got.Code != 200 {
		t.Fatal(got.Body)
	}
	if result := patch("retry", scale); result.Code != 200 || result.Body.String() != accepted.Body.String() || s.Find("web").Spec.Revision != "v2" || s.Find("web").Generation != 3 {
		t.Fatal("replay changed the latest deployment")
	}
	if patch("retry", `{"replicas":2}`).Code != 409 {
		t.Fatal("different mutation reused a key")
	}
}

func request(h http.Handler, method, path, key, tag, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer test")
	r.Header.Set("Idempotency-Key", key)
	if tag == "*" {
		r.Header.Set("If-None-Match", "*")
	} else if tag != "" {
		r.Header.Set("If-Match", tag)
	}
	result := httptest.NewRecorder()
	h.ServeHTTP(result, r)
	return result
}

func TestConditionalEditsAndReplayAcrossNameReuse(t *testing.T) {
	h := New(&memory{s: cluster.New(time.Now())}, "test")
	const path = "/v1/workloads/web"
	call := func(method, key, tag, body string, code int) string {
		t.Helper()
		out := request(h, method, path, key, tag, body)
		if out.Code != code {
			t.Fatalf("%s %s returned %d, want %d: %s", method, key, out.Code, code, out.Body)
		}
		return out.Header().Get("ETag")
	}
	call("PUT", "0", "", webSpec, 428)
	first := call("PUT", "1", "*", webSpec, 201)
	if first == "" || call("GET", "", "", "", 200) != first {
		t.Fatal("missing or inconsistent tag")
	}
	next := call("PUT", "2", first, webSpec, 200)
	if next == first {
		t.Fatal("tag did not change")
	}
	if call("PUT", "2", first, webSpec, 200) != next {
		t.Fatal("replay must return original tag")
	}
	call("PUT", "2", next, webSpec, 409)
	call("DELETE", "3", first, "", 412)
	call("DELETE", "4", next, "", 200)
	call("GET", "", "", "", 404)
	newTag := call("PUT", "5", "*", webSpec, 201)
	if first == newTag || call("PUT", "1", "*", webSpec, 201) != first {
		t.Fatal("identity mismatch after recreate")
	}
	call("PUT", "6", first, webSpec, 412)
}

func TestConcurrentDuplicateCreatesCommitOnce(t *testing.T) {
	s := cluster.New(time.Now())
	h := New(&memory{s: s}, "test")
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			out := request(h, "PUT", "/v1/workloads/web", "shared", "*", webSpec)
			if out.Code != 201 {
				t.Errorf("replay returned %d", out.Code)
			}
		})
	}
	wg.Wait()
	if len(s.Events) != 1 || len(s.Workloads) != 1 || len(s.Requests) != 1 {
		t.Fatal("duplicate side effects")
	}
}

func TestRetiredWriterKeepsVolumeBinding(t *testing.T) {
	h := New(&memory{s: cluster.New(time.Now())}, "test")
	const writer = `{"kind":"writer","revision":"v1","cpu":1500,"memory":1536,"replicas":1,"volume":"V1"}`
	const path = "/v1/workloads/db"
	first := request(h, "PUT", path, "create", "*", writer)
	if first.Code != 201 {
		t.Fatal(first.Body)
	}
	if got := request(h, "DELETE", path, "retire", first.Header().Get("ETag"), ""); got.Code != 200 {
		t.Fatal(got.Body)
	}
	if got := request(h, "PUT", path, "steal", "*", writer); got.Code != 409 {
		t.Fatalf("new identity claimed retained data: %d", got.Code)
	}
}

func TestInvalidSpecCannotStopOrStartWork(t *testing.T) {
	h := New(&memory{s: cluster.New(time.Now())}, "test")
	for _, input := range []string{
		webSpec + "{}", strings.Replace(webSpec, `,"replicas":2`, "", 1),
		strings.Replace(webSpec, "v1", "unknown", 1), strings.Replace(webSpec, "2}", `2,"sleep":true}`, 1),
		strings.Replace(webSpec, "}", `,"command":"forbidden"}`, 1),
	} {
		if got := request(h, "PUT", "/v1/workloads/web", "test", "*", input); got.Code != 400 {
			t.Errorf("input %q returned %d", input, got.Code)
		}
	}
}

func TestBrowserIsReadOnlyAndRedactsPrivateFields(t *testing.T) {
	now := time.Now()
	s := cluster.New(now)
	s.Workers["A"].Session = "private-session"
	s.Workers["A"].LastSeen = now
	s.Requests["private-request"] = cluster.Receipt{}
	s.Record(now, "u1", "accepted", "<script>unsafe</script>", "")
	h := New(&memory{s: s}, "test")
	for _, tc := range []struct {
		method, path string
		login        bool
		code         int
	}{
		{"GET", "/healthz", false, 200}, {"GET", "/", false, 401}, {"GET", "/", true, 200},
		{"GET", "/v1/cluster", true, 200}, {"PUT", "/v1/workloads/web", true, 401},
	} {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		if tc.login {
			req.SetBasicAuth("operator", "test")
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != tc.code || strings.Contains(w.Body.String(), "private-") || strings.Contains(w.Body.String(), "<script>") {
			t.Errorf("%s %s returned unexpected %d or unsafe body", tc.method, tc.path, w.Code)
		}
	}
	if s.Workers["A"].Session != "private-session" {
		t.Fatal("redaction mutated the snapshot")
	}
}
