# Engineering decisions

## 1. Isolate policy from runtime effects

The scheduler accepts a snapshot and returns a worker or rejection reason. The controller mutates a private cluster aggregate using explicit time. Transport, SQL and Docker calls stay outside both packages. The simulator can reorder reports without sleeping. The native build checks the transitive dependency boundary.

**Cost.** Data crosses the worker protocol and the persistence boundary in distinct representations. The generated wire contract requires conversion tests.

**Revisit when** policy needs new evidence. Add it to the snapshot with a freshness rule before giving a decision package a remote dependency.

## 2. One durable cluster aggregate

All three workers share one PostgreSQL row. An update owns the row through validation, resource accounting, mutation and commit. A controller term rejects a superseded writer. Readers use a published immutable snapshot, so serving traffic requires no SQL request. Retrying a lost acknowledgment starts by reading the actual durable state.

**Cost.** Every commit rewrites a growing JSON document. Storage serializes even independent workers. One-second clock ticks also write a snapshot. Keeping replay receipts, retired boot IDs and tombstones forever is appropriate only for small, trusted experiments. A larger system could replace the boot history with a durable monotonic worker incarnation number.

**Revisit when** a trace misses its RPC budget, receipt growth dominates or unrelated clusters contend. Measure database wait, serialization cost and bytes written. Introduce explicit receipt retention with a documented retry horizon. Partition first by cluster. If one cluster still dominates, move reports into per-worker rows and reserve resources under a consistent transactional lock order.

## 3. Group only work that is already waiting

Individual commits missed deadlines when 300 agents reported together. A bounded channel lets one consumer commit the next group of up to 32 waiting reports. The first report never waits for a timer. Validate reports separately, reconcile once and send replies after the common commit. A store failure makes all live callers retry. [Paired trials](results.md#grouping-worker-reports) show the effect.

**Cost.** Grouped workers share a commit outcome. The consumer must discard expired work, avoid refreshing stale sequences and handle abandoned callers. The queue admits up to 64 pending reports and rejects excess with gRPC ResourceExhausted.

**Revisit when** the queue fills under sustained demand or large inventories dominate. Try versioned deltas with periodic full synchronization. Protect heartbeat capacity before increasing queue depth.

## 4. Preserve the local writer during uncertainty

Bind V1 to a workload UID and a single worker. A timeout changes the evidence available to the controller. It cannot revoke disk access. Confirm exit, removal, the absence of competing mounts and a versioned stop before assigning a replacement.

**Cost.** A lost agent, unresolved Docker call or lost disk can block progress indefinitely. The host and daemon are trusted. PostgreSQL replication and cross-host failover are outside this experiment.

**Revisit when** a storage system can prove exclusive access on the replacement and the prior owner cannot write. Specify recovery time and data-loss targets, then test stale-owner return and restore.

## 5. Treat placement as a policy choice

Use hard constraints first. Packing minimizes the sum of remaining CPU and memory fractions. Spreading minimizes same-workload copies before comparing packing scores. Stable IDs break ties. Integer cross products avoid rounding-dependent choices.

**Cost.** Packing can strand memory on a CPU-full worker. Spreading can consume another worker. Neither knows future requests. The seeded replay measures completed work, deadline misses and correlated loss separately.

**Revisit when** real traces show the cost of one lost worker exceeds the benefit of concentration, or CPU and memory are poor predictors of the limiting resource.

## 6. Keep the proxy and scheduler in one process

The proxy reads the same snapshot the controller publishes. It rejects stale evidence on every request. A one-minute idle policy applies only to the single-replica HTTP fixture. Concurrent requests share a wake transition and a bounded wait queue.

**Cost.** A controller restart interrupts HTTP. An idle inbound endpoint can still be doing essential background work. This policy would be inappropriate for workers or the database.

**Revisit when** a serving availability objective must survive control-plane restarts. Split out the proxy and require explicit version acknowledgments, expiry and drain tests before retiring old targets.
