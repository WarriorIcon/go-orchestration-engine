// Package httpapi serves the local operator API and read-only cluster dashboard.
package httpapi

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
)

type Store interface {
	Snapshot() *cluster.State
	Update(context.Context, func(*cluster.State) error) error
}

// New accepts browser Basic auth for reads only. A browser must never be able
// to mutate state by automatically attaching its cached login to a request.
func New(store Store, token string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		dashboard(w, store.Snapshot(), time.Now())
	})
	mux.HandleFunc("GET /v1/cluster", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, publicState(store.Snapshot()))
	})
	mux.HandleFunc("GET /v1/events", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, recent(store.Snapshot(), r.URL.Query().Get("uid"), 100))
	})
	workloads := "/v1/workloads/{name}"
	mux.HandleFunc("GET "+workloads, func(w http.ResponseWriter, r *http.Request) {
		item := store.Snapshot().Find(r.PathValue("name"))
		if item == nil {
			problem(w, 404, "workload not found")
			return
		}
		w.Header().Set("ETag", tag(item.UID, item.Generation))
		writeJSON(w, 200, item.Spec)
	})
	mux.HandleFunc("GET "+workloads+"/status", func(w http.ResponseWriter, r *http.Request) {
		s := store.Snapshot()
		item := s.Find(r.PathValue("name"))
		if item == nil {
			problem(w, 404, "workload not found")
			return
		}
		writeJSON(w, 200, statusOf(s, item, time.Now()))
	})
	for _, pattern := range []string{"PUT " + workloads, "DELETE " + workloads, "PATCH " + workloads + "/scale"} {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			mutate(w, r, store)
		})
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if r.Method == http.MethodGet && r.URL.Path == "/healthz" {
			writeJSON(w, 200, map[string]string{"status": "up"})
			return
		}
		auth, bearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !bearer && (r.Method == http.MethodGet || r.Method == http.MethodHead) {
			if user, password, ok := r.BasicAuth(); ok && user == "operator" {
				auth = password
			} else {
				auth = ""
			}
		} else if !bearer {
			auth = ""
		}
		if token == "" || subtle.ConstantTimeCompare([]byte(auth), []byte(token)) != 1 {
			if r.URL.Path == "/" {
				w.Header().Set("WWW-Authenticate", `Basic realm="cluster"`)
			} else {
				w.Header().Set("WWW-Authenticate", "Bearer")
			}
			problem(w, 401, "operator authentication required")
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func problem(w http.ResponseWriter, code int, message string) {
	writeJSON(w, code, map[string]string{"error": message})
}

func writeJSON(w http.ResponseWriter, code int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(value)
}
