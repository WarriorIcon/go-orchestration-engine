# Recover HTTP capacity during loss of worker contact

An operator needs to distinguish a dead process from a lost control connection. The failure can look identical to a scheduler. Restoring a web replica is safe for an independent read-only service. Starting another database writer on the same volume can destroy data.

## Decision and scope

Use one local cluster, two disposable HTTP replicas and one pinned writer. Restore the web target when capacity allows. Preserve uncertain ownership and block the database replacement. Run a separate planned database restart to test the other side of the policy. The operator should be able to reconstruct the decision from observed identities, assignments and events.

| Requirement | Implementation and test | Operator signal |
| --- | --- | --- |
| Retain V1 until an authorized stop is proven | [Compare the owner and exact stop](../internal/controller/report.go), [delay creation while stopping](../internal/worker/agent_test.go), verify runtime exit order in [Docker](../integration/engine_test.go). | Blocked reason, volume owner, runtime ID and marker reads |
| Recover two HTTP targets with spare capacity | [Replay reordered reports](../cmd/sim/main.go), then [partition A](../internal/drill/outage.go) and identify two successful responses from distinct current attempts. | Route count, service gap, last heartbeat to recovery and HTTP failures |
| Never route an unready rollout | [Reject a bad candidate](../internal/controller/web_test.go) while [probing under traffic](../internal/drill/rollout.go). | Paused revision, selected attempts, failed proxy requests |
| Keep retries safe across lost responses | [Race duplicate operator requests](../integration/engine_test.go) and [test workers after an uncertain create](../internal/worker/agent_test.go). | One receipt, one generation and stable runtime identity |
| Degrade predictably under store failure | [Pause the control database](../integration/store_test.go), observe route expiry and resume with the same identities. | 503 on stale routes, resync event, bounded worker age |

## Delivery order

Start with deterministic eligibility and reservation tests. Run the controller with a fake clock before enabling real Docker operations. Introduce authenticated worker synchronization and a durable plan, then the echo service and finally the writer. Before changing scheduling policy, replay the same trace and compare completion, worker time and failure concentration. Enable it on a disposable workload first.

## Acceptance and escalation

The safety threshold is zero conflicting writer starts, unauthorized dispatches or overcommitted reservations. A missing interval in writer evidence is inconclusive. Stop the trial and preserve the journal, database and runtime timeline. Never force an owner change to meet a recovery target.

For the web target, aim for p95 below 25 seconds over 20 independent trials with warm images, spare capacity and 10 requests per second. Verify the starting placement before each trial. Count a timeout as a failed trial and report request errors separately. The [initial observations](results.md) do not establish that percentile.

If an update degrades health, keep the selected working revision, reapply its specification with a new generation and verify both target identities. A policy rollback affects future placements. It cannot revoke commands already delivered. See the [runbook](runbook.md) for the response to ambiguous state and handoff details.
