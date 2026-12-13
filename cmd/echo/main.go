// Command echo identifies the exact web allocation reached through the proxy.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	revision, id := os.Getenv("REVISION"), os.Getenv("ALLOCATION_ID")
	if id == "" || (revision != "v1" && revision != "v2" && revision != "broken") {
		return errors.New("expected an allocation ID and an approved revision")
	}
	server := &http.Server{
		Addr: ":8080", Handler: handler(revision, id),
		ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 3 * time.Second,
		WriteTimeout: 3 * time.Second, IdleTimeout: 15 * time.Second,
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- server.ListenAndServe() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		err := server.Shutdown(shutdown)
		if err != nil {
			_ = server.Close()
		}
		if serveErr := <-done; !errors.Is(serveErr, http.ErrServerClosed) {
			return serveErr
		}
		return err
	}
}

func handler(revision, id string) http.Handler {
	mux := http.NewServeMux()
	identify := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		if r.URL.Path == "/ready" && revision == "broken" {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"revision": revision, "allocation": id})
	}
	mux.HandleFunc("GET /ready", identify)
	mux.HandleFunc("GET /{$}", identify)
	return mux
}
