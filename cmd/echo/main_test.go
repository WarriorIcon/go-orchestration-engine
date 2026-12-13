// Check that a broken revision fails readiness but still identifies a misrouted request.

package main

import (
	"encoding/json"
	"net/http/httptest"
	"testing"
)

func TestEcho(t *testing.T) {
	for _, tc := range []struct {
		revision, path string
		want           int
	}{{"v1", "/", 200}, {"v2", "/ready", 200}, {"broken", "/ready", 503}, {"broken", "/", 200}} {
		w := httptest.NewRecorder()
		handler(tc.revision, "web-1").ServeHTTP(w, httptest.NewRequest("GET", tc.path, nil))
		var got map[string]string
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || w.Code != tc.want || got["allocation"] != "web-1" || got["revision"] != tc.revision {
			t.Errorf("%+v returned %d %q", tc, w.Code, w.Body.String())
		}
	}
}
