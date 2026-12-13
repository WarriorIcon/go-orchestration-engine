# Operator runbook

Run the commands below from the checkout root using Bash on Linux. The controller and agents run as processes owned by your user. Docker runs the fixed control database and the managed fixtures. The UI refreshes every three seconds. All listeners and published workload ports bind to loopback.

## Inspect a deployment

```bash
make up
make status
source .lab/demo/config
curl -fsS "http://$PROXY_ADDR/"
curl -fsS -H "Authorization: Bearer $OPERATOR_TOKEN" \
  "http://$API_ADDR/v1/workloads/web/status" | python3 -m json.tool
```

Open the printed dashboard URL with the username `operator` and the locally generated operator token. Use the token only on the operator listener. Avoid printing the configuration or sharing the worker journals. `GET /healthz` only proves that the HTTP process responds.

| Operator request | Meaning |
| --- | --- |
| `GET /v1/cluster` | Worker age, desired and applied plans, allocations, volume ownership and recent decisions |
| `GET /v1/workloads/{name}` | Desired spec with a strong ETag containing workload UID and generation |
| `GET /v1/workloads/{name}/status` | Last evaluated generation, selected routes, readiness, revision and reasons |
| `GET /v1/events?uid={uid}` | Up to 100 matching decisions, newest first, from the rolling 256 events |
| `PUT /v1/workloads/{name}` | Create with `If-None-Match: *` or replace using the exact `If-Match` tag |
| `PATCH /v1/workloads/{name}/scale` | Set only the replica count with a current tag |
| `DELETE /v1/workloads/{name}` | Retire a UID with a current tag. A bound volume stays bound. |
| `GET /metrics` | Bearer-authenticated Prometheus text counters and gauges |

Reads support Basic or Bearer authentication except for metrics, which require Bearer. All mutations require a bearer token and an `Idempotency-Key`. A new spec returns 201, a successful edit or retirement returns 200. The response identifies the committed intent. Check status to see what actually serves. A missing precondition returns 428, a stale tag returns 412 and reuse of a key for another request returns 409. On an uncertain result, retry the exact original method, body, tag and key.

`Availability` reflects current route or writer readiness at read time. `Reason` records the controller's last decision. During a store interruption, the last decision may still read `Serving` even after the route has expired. Check `Availability` and the `Serving` count for current HTTP capacity. A writer with an outstanding assignment and no fresh proof of readiness shows `Unknown`. It could still be accepting writes.

Use unique lowercase JSON fields. A scale-only PATCH preserves an existing rollout pause and retry budget. A full PUT explicitly retries the specification. If a rollout drill loses contact during cleanup, inspect the current UID, tag and revision before reapplying the healthy specification. Avoid overwriting concurrent operator changes.

### Try an independent service

The following creates a small stateless service. Run it with the variables loaded above. Use one request ID for this intent and save the returned tag.

```bash
key=$(openssl rand -hex 12)
curl -fsSi -X PUT "http://$API_ADDR/v1/workloads/example" \
  -H "Authorization: Bearer $OPERATOR_TOKEN" \
  -H "Idempotency-Key: $key" -H 'If-None-Match: *' \
  -H 'Content-Type: application/json' \
  --data '{"kind":"web","revision":"v1","cpu":100,"memory":128,"replicas":1,"policy":"spread"}'
```

Once ready, `curl -fsS "http://$PROXY_ADDR/example"` returns its allocation ID. Retire only this example before running the default drills.

```bash
tag=$(curl -fsS -H "Authorization: Bearer $OPERATOR_TOKEN" \
  "http://$API_ADDR/v1/workloads/example/status" | python3 -c 'import json,sys; print(json.load(sys.stdin)["Tag"])')
curl -fsS -X DELETE "http://$API_ADDR/v1/workloads/example" \
  -H "Authorization: Bearer $OPERATOR_TOKEN" \
  -H "Idempotency-Key: retire-$key" -H "If-Match: $tag"
```

The web catalog allows `v1`, `v2` and `broken`. These model different deployment revisions with one fixed echo image and a revision setting. The third intentionally fails its readiness probe. The database fixture accepts `kind=writer`, `revision=v1`, `volume=V1` and zero or one replica. To stop and later resume it, change its count, preserving its UID. Deleting it leaves the volume unavailable to future UIDs.

## Diagnose by symptom

| Signal | First check | Safe response |
| --- | --- | --- |
| `Pending:ResizeCapacity` | Compare the requested CPU and memory with reservations on A. | Keep the existing writer running. Free capacity or reduce the request. Once the stop begins, wait for the successor before editing its budget again. |
| `Pending:RecoveryPaused` | Inspect the last serving revision and worker errors after five failed recoveries. | Correct the underlying failure, then PUT the known working specification with the current tag and a new request key. |
| `Blocked:WriterUnreachable` | Compare the last report from A, V1 owner and immutable runtime ID. | Restore A’s control path. Require matching inventory, a fresh SQL probe and a marker read before declaring recovery. |
| Unexpected V1 mounts or missing journal | Inspect labels, the named volume, pending operations and the prior worker journal. | Quiesce the test client. Preserve the evidence and stop issuing new starts. Keep the claim while identity is uncertain. |
| Web replicas below target for 25 s | Compare worker age, both resource budgets, selected attempts and candidate probe status. | Restore connectivity or capacity. For a paused rollout, reapply the last working spec using a fresh tag and key. Confirm the actual revision on both routes. |
| Proxy 503 | Check `orch_fresh_workers` and `orch_routed_replicas`. During wake also inspect concurrent demand. | Restore the store or workers first. Retry a sleeping service’s GET after the indicated delay. |
| Operations stall | Compare `orch_transition_seconds_total` and `orch_transitions_total` over the same interval. Check `orch_rejected_transitions_total` and worker logs. | Pause new edits. Let agents resynchronize. A rejected transition includes intentional conflicts and replays as well as store errors. |

Use `docker ps -a --filter "label=orch.run=$RUN_ID"` for managed containers and `docker ps -a --filter "volume=$RUN_ID-v1"` for other potential mounts. Inspect `.lab/demo/control.log` and `.lab/demo/A.log` locally. Keep secrets, raw logs and infrastructure state out of reports.

## Lifecycle

- `make up` builds a cleanly stopped stack. During an active run it rejoins missing processes with the existing binaries, image IDs and worker journals. Use it to retry an interrupted startup or recover a dead worker. To use a newer build, complete `make down` first.
- `make restart` restarts the control process and rejoins missing agents. The proxy is unavailable while it restarts. The command waits for the default two web replicas and writer. Inspect status directly when operating a custom goal.
- `make demo` deliberately restarts the writer after verifying adoption. Restoring the web baseline before a repeat can temporarily take the demo web replica count to zero.
- `make rollout` keeps the most recent healthy revision after rejecting the broken one. `make wake` temporarily sets the default web workload to one replica and enables idle sleep. Keep background HTTP checks off while waiting for sleep.
- `make down` suspends scheduling, recovers missing processes, requests a stop for every managed attempt and waits for confirmation. It checks Docker for remaining run-owned containers and V1 mounts before reporting success. Keep the checkout’s `.lab/demo` directory with both retained volumes. A clean shutdown preserves the spec and worker journals.
- If shutdown fails, preserve `.lab/demo/images`, the suspension marker and all journals. Compare the recorded image IDs with the running containers. Check the metadata volume and worker logs. After correcting the issue, retry `make down`. A missing identity record or unexpected mount requires inspection before rebuilding anything.
- `make test` allocates separate ports, credentials, a unique Compose project, workload network and labeled containers. Its exit handler cleans up the test’s Docker resources. Local test logs stay under the ignored `.lab/` directory.
- `make lifecycle` runs a separate disposable stack through controller and worker loss, shutdown, retained-volume reuse and a deliberately invalid image record. The test checks that adoption preserves the original runtime IDs and a failed shutdown can be retried.

For handoff, record the run time, affected workload UID, desired generation, last accepted report, held claims, most recent verified write, actions taken, outstanding uncertainty and the next owner. Never infer data loss from missing readiness alone.
