# VM lifecycle experiment

Run `go run ./cmd/vmsim` and `go test ./internal/vm`. These use an in-memory provider and a second logical cluster named `guests`. They need no credentials and create no cloud resources.

The unit of work is a VM. A pool advertises a cluster, zone, shape and a CPU and memory budget. The same placement filter used by the container controller checks runtime and remaining quota. This experiment accepts only stateless assignments.

1. Reserve quota and save a stable request ID before issuing a create. The command serializes a checkpoint in memory.
2. The provider accepts the create and drops its reply. Reload the checkpoint and query the request ID to recover the existing operation.
3. Request a stop during boot. Let the guest finish booting afterward. A retired instance stays out of routing even if its guest probe succeeds.
4. Release quota only after observing termination. A boot deadline initiates cleanup. It never authorizes reuse of uncertain capacity.

The fake provider retains idempotency keys, lets the controller query outstanding creates, and prevents a delayed create from reopening a terminated key. A real adapter would need equivalent guarantees or a blocked state for unresolved operations. Production integration would also need a transactional quota ledger, durable checkpoints, provider authentication, bounded RPCs and a tested ownership check before deleting any instance.
