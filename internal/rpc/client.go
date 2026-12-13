// A worker keeps its last good plan during an outage and accepts only matching replies.

package rpc

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"time"

	pb "github.com/WarriorIcon/go-orchestration-engine/api/worker/v1"
	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type Agent interface {
	Inventory() (int64, []cluster.Observation)
	Apply(cluster.Plan) error
}

type Client struct {
	Node, Token string
	Remote      pb.WorkersClient
	Agent       Agent
	// Paused simulates a lost control path while local runtime inspection continues.
	Paused func() bool
}

func (c Client) Run(ctx context.Context) error {
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+c.Token)
	reg := &pb.Registration{Node: c.Node, BootId: rand.Text()}
	var session string
	var seq int64
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		if c.Paused == nil || !c.Paused() {
			if session == "" {
				call, cancel := context.WithTimeout(ctx, time.Second)
				result, err := c.Remote.Register(call, reg)
				cancel()
				if err == nil {
					session = result.Id
				} else if fatalRPC(err) {
					return err
				}
			}
			if session != "" {
				seq++
				err := c.exchange(ctx, session, seq)
				if err != nil && ctx.Err() == nil {
					if fatalRPC(err) {
						return err
					}
					slog.Warn("sync unavailable", "code", status.Code(err).String())
				}
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func fatalRPC(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return false
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.Aborted, codes.Canceled, codes.DeadlineExceeded, codes.ResourceExhausted:
		return false
	default:
		return true
	}
}

func (c Client) exchange(ctx context.Context, session string, seq int64) error {
	applied, items := c.Agent.Inventory()
	call, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	resp, err := c.Remote.Sync(call, encodeReport(cluster.Report{Node: c.Node, Session: session, Sequence: seq, Applied: applied, Inventory: items}))
	if err != nil {
		return err
	}
	if call.Err() != nil {
		return call.Err()
	}
	if resp.Node != c.Node || resp.Session != session || resp.Sequence != seq || resp.Version < applied {
		return errors.New("mismatched plan response")
	}
	return c.Agent.Apply(decodePlan(resp))
}
