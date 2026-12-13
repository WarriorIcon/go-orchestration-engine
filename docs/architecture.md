# How a request becomes a running workload

```mermaid
flowchart LR
    user[Operator] -->|Conditional HTTP| api
    subgraph host[Go control process]
      api[Operator API] --> tx[Transaction]
      rpc[Worker gRPC] --> tx
      clock[One second tick] --> tx
      tx --> planner[Reconcile and place]
      planner --> tx
      tx -->|After commit| snap[Read-only snapshot]
      snap --> proxy[HTTP proxy]
      snap --> ui[Dashboard]
    end
    tx <-->|Row lock| store[(Control PostgreSQL)]
    agents[Go agents A, B, C] <-->|Inventory and plan| rpc
    agents -->|Docker CLI| web[Echo replicas]
    agents -->|Worker A only| db[(Workload PostgreSQL on V1)]
    browser[HTTP client] --> proxy
    proxy -->|Selected and fresh| web
    check[Independent marker client] -->|SQL| db
```

The diagram separates the two databases. One holds the operator’s goal and scheduling decisions. The other belongs to the workload and can remain writable while its agent loses contact. Agents never receive the control database connection string from the launcher.

## Commit before actuation

1. The [HTTP handler](../internal/httpapi/mutation.go) validates a fixed template and a conditional request. The workload UID survives changing revisions. A generation counts operator edits. The same idempotency key and identical request replay a saved receipt.
2. The [store](../internal/postgres/store.go) serializes writers through snapshot publication. Inside a PostgreSQL transaction, it locks one cluster row, verifies the controller term and decodes a private copy. A stale controller cannot commit. Every transaction reloads the durable row, including after an uncertain commit.
3. The [controller](../internal/controller/reconcile.go) compares desired slots against observed attempts. A missing slot requires a reservation. The [scheduler](../internal/scheduler/placement.go) filters ineligible workers before scoring. Unconfirmed stops, candidates and unreachable attempts count against capacity.
4. The transaction saves the specification, receipt, assignments, plan versions and recent events together. The controller publishes the new immutable snapshot only after commit. A one-second tick also revisits outstanding work, so progress does not require another API call.
5. The agent pulls a complete plan through [Workers.Sync](../api/worker/v1/worker.proto). Docker calls run outside the transaction. The agent journals intent before each side effect and inspects the exact identity on the next pass.

## What makes a report acceptable?

| Evidence | Protects against |
| --- | --- |
| Per-node bearer token, boot session and retired boot IDs | Another node reporting for A, an old process reporting after a restart, or a delayed registration displacing its successor |
| Strictly increasing sequence in the current session | Replayed heartbeats extending freshness |
| Applied version between the prior acknowledgment and issued version | A rolled-back worker journal or a claim to have applied a future plan |
| Matching allocation, runtime and increasing probe sequence | A cached success reviving a retired endpoint |
| Exact stop version, allocation, known runtime ID and post-stop inspection | Releasing an owner or capacity after an unrelated stop |

Every two seconds a worker attempts one Sync with a one-second deadline. The server queues at most 64 reports and commits up to 32 already waiting at once. It never waits to fill a group. Each report is checked independently. A database error invalidates provisional decisions for the entire group. An expired caller cannot block completion for the others.

## A partition in time

```mermaid
sequenceDiagram
    participant A as Worker A
    participant C as Controller and proxy
    participant B as Worker B
    participant P as Workload PostgreSQL
    participant D as Drill client
    A->>C: Last inventory with web and writer
    Note over A,C: Only Sync is suppressed
    C->>C: Six seconds without new probe evidence, expire route
    C->>C: Ten seconds without Sync, retain V1 and reserve web on B
    B->>C: Pull plan
    C-->>B: Start replacement
    D->>P: Commit row while A is unknown
    P-->>D: Commit succeeds
    B->>C: Report ready replacement
    D->>C: GET requests return two allocation IDs
    A->>C: Reconnect with old web and original writer
    C-->>A: Keep writer and stop superseded web
    A->>C: Confirm exact stop after inspection
    C->>C: Release old web reservation
```

The proxy checks session freshness, selection and probe age on each dispatch. Each workload has its own round-robin counter so interleaved requests to other services cannot starve a replica. Agents require two successful probes and invalidate samples older than two seconds before sending. The controller times new probe evidence from report receipt. A failed route lookup returns 503.

During a planned rollout the controller promotes one ready candidate, deselects its predecessor, waits ten seconds and requests its stop. The proxy shares the same published snapshot and limits upstream calls to eight seconds. The response’s plan version belongs to the worker. There is no distributed route acknowledgment. A candidate that fails to become ready within 30 seconds pauses the rollout.

Each HTTP slot records its last serving specification and a separate recovery budget. If the serving process exits during a paused rollout, the controller can restore that revision after the old attempt retires. Five consecutive recovery failures require operator intervention. An unconfirmed stop on an expired worker still consumes its original capacity. It does not prevent a rollout on reachable workers with spare resources.

## The volume invariant

Only A may host V1. The controller records the bound workload UID separately from the active writer attempt. It grants initialization once. If a stop reaches the agent before it ever records create intent, the agent can return that unused grant in its durable stop acknowledgment. A missing container alone proves nothing. Once creation may have begun, a successor must find the labeled volume, matching on-disk ownership marker and initialized PostgreSQL data directory.

For a writer resize, the controller verifies that A can fit the requested resources after crediting only the writer being replaced. It holds the larger CPU and memory requirements of the old and new specs separately during retirement. The replacement gets first access to the released capacity in the same transaction. A resize can still require downtime because two writers cannot overlap.

The [worker](../internal/worker/agent.go) serializes runtime actions and persists the stop before releasing capacity. A pending create with no inspectable result stays unresolved. The [Docker adapter](../internal/docker/inspect.go) checks actual mounts, including unexpected consumers. Stop acknowledgment follows removal and another inspection. Deleting a service name cannot transfer its volume to another UID.

The single-writer property assumes one trusted executor, intact journals and exclusive control of the local daemon. A privileged outside process could mount the volume independently. A second host would need externally enforced fencing and a verified copy of the data. A lease alone cannot provide either.

## Failure of the controller or its store

A restart loads the durable state with readiness cleared. A gap of six seconds without a successful commit also starts a fresh observation window. Agents get ten seconds to report before silence triggers replacement. This prevents the first returning agent from receiving every surviving peer’s work after a database stall. The proxy expires its cached evidence independently while SQL is unavailable.

The current store retains 256 decision events. Receipts, retired boot IDs and workload tombstones persist for the life of the local cluster. The [design decisions](decisions.md) describe the cost of retaining these in one row.
