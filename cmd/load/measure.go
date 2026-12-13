// Fixed reporting windows keep a slow request from silently delaying all subsequent arrivals.

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"time"

	pb "github.com/WarriorIcon/go-orchestration-engine/api/worker/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	period   = 2 * time.Second
	deadline = time.Second
)

type config struct {
	mode            string
	workers, rounds int
}

func (c config) valid() bool {
	return c.workers >= 1 && c.workers <= 1000 && c.rounds >= 1 && c.rounds <= 30 &&
		(c.mode == "burst" || c.mode == "staggered")
}

func (c config) offset(worker, round int) time.Duration {
	at := time.Duration(round) * period
	if c.mode == "staggered" {
		at += time.Duration(worker) * period / time.Duration(c.workers)
	}
	return at
}

type agent struct{ node, session, token string }
type sample struct {
	latency, lag time.Duration
	code         codes.Code
}

func measure(ctx context.Context, cfg config, client pb.WorkersClient, agents []agent) (summary, error) {
	if !cfg.valid() || len(agents) != cfg.workers {
		return summary{}, errors.New("invalid benchmark inputs")
	}
	samples := make([]sample, cfg.workers*cfg.rounds)
	var group sync.WaitGroup
	start := time.Now().Add(100 * time.Millisecond)
	for i, a := range agents {
		group.Go(func() {
			parent := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+a.token)
			for round := range cfg.rounds {
				due := start.Add(cfg.offset(i, round))
				timer := time.NewTimer(time.Until(due))
				select {
				case <-ctx.Done():
					timer.Stop()
					return
				case <-timer.C:
				}
				samples[i*cfg.rounds+round] = send(parent, client, due, a, int64(round+1))
			}
		})
	}
	group.Wait()
	if err := ctx.Err(); err != nil {
		return summary{}, err
	}
	// Include each complete two-second reporting window in the denominator,
	// plus overrun beyond the final window. A burst never gets a shorter window.
	elapsed := max(time.Since(start), period*time.Duration(cfg.rounds))
	return summarize(samples, elapsed), nil
}

func send(parent context.Context, client pb.WorkersClient, due time.Time, a agent, seq int64) sample {
	ctx, cancel := context.WithTimeout(parent, deadline)
	defer cancel()
	begin := time.Now()
	resp, err := client.Sync(ctx, &pb.Report{Node: a.node, Session: a.session, Sequence: seq})
	s := sample{lag: begin.Sub(due), latency: time.Since(begin), code: status.Code(err)}
	if err == nil {
		if resp == nil || resp.Node != a.node || resp.Session != a.session || resp.Sequence != seq || len(resp.Assignments) != 0 {
			s.code = codes.DataLoss
		}
	} else if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		s.code = codes.DeadlineExceeded
	}
	return s
}

type summary struct {
	total, completed, deadlines, other int
	window, p99, lagP99                time.Duration
}

func summarize(samples []sample, window time.Duration) summary {
	result := summary{total: len(samples), window: window}
	var latencies, lags []time.Duration
	for _, s := range samples {
		lags = append(lags, s.lag)
		switch s.code {
		case codes.OK:
			result.completed++
			latencies = append(latencies, s.latency)
		case codes.DeadlineExceeded:
			result.deadlines++
		default:
			result.other++
		}
	}
	result.p99, result.lagP99 = p99(latencies), p99(lags)
	return result
}

func p99(values []time.Duration) time.Duration {
	if len(values) == 0 {
		return 0
	}
	slices.Sort(values)
	return values[(99*len(values)+99)/100-1]
}

func (s summary) print(out io.Writer, cfg config) {
	fmt.Fprintf(out, "Loopback gRPC Sync + PostgreSQL   mode=%s workers=%d rounds=%d   empty inventories, one shared connection\n", cfg.mode, cfg.workers, cfg.rounds)
	fmt.Fprintf(out, "attempts=%d completed=%d deadlines=%d other_errors=%d\n", s.total, s.completed, s.deadlines, s.other)
	fmt.Fprintf(out, "window=%s offered=%.2f/s completed=%.2f/s\n", s.window.Round(time.Millisecond), float64(s.total)/s.window.Seconds(), float64(s.completed)/s.window.Seconds())
	latency := "n/a"
	if s.completed > 0 {
		latency = s.p99.Round(time.Microsecond).String()
	}
	fmt.Fprintf(out, "successful_rpc_p99=%s generator_lag_p99=%s deadline=%s\n", latency, s.lagP99.Round(time.Microsecond), deadline)
	if s.completed != s.total || s.p99 >= 500*time.Millisecond {
		fmt.Fprintln(out, "Trial missed the lab target. Inspect failures and generator lag before increasing the load.")
	}
}
