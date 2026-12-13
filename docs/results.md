# Local measurements

These observations are from a Linux amd64 Ubuntu WSL 2 environment with 12 visible CPUs, about 24 GiB of memory, Go 1.27.5, Docker Desktop with Engine 29.9.2 and a pinned PostgreSQL 16 Alpine image. All processes shared the host. Local background load varied. No independent network, disk or host failure was induced.

## Worker partition

`make demo` and the isolated `make test` suite both suppress only worker A’s control exchanges. The harness checks the initial placement, preloads the images, sends an HTTP probe about every 100 ms and commits directly to PostgreSQL after the worker expires. It measures from the last accepted Sync to observing successful responses from the survivor and a distinct replacement after recovery.

| Trial | Recovery | HTTP requests | HTTP failures |
| --- | ---: | ---: | ---: |
| Interactive baseline | 14.303 s | 143 | 0 |
| Isolated integration baseline | 12.394 s | 119 | 0 |
| Isolated integration with grouped reports | 12.115 s | 116 | 0 |
| Repeated demo after resetting web placement | 12.170 s | 119 | 0 |
| Isolated integration with per-slot recovery | 12.449 s | 122 | 0 |
| Live demo captured in the README | 12.483 s | 122 | 0 |

The first two runs preceded grouped reports. Several runs shared the host with other verification work. Do not infer a causal change in recovery speed. These samples are insufficient for a reliable tail percentile. The HTTP loop is sequential and can issue fewer probes during slow responses.

The original writer committed a second marker while the controller reported it unreachable. The returning worker reported the same runtime. A controlled replacement then read both markers. The isolated test also required Docker to report the original writer’s exit followed by exactly one replacement start in the measured interval.

## Rollout, store loss and wake

- One integration run sent 336 successful requests during a healthy rollout and 336 while a deliberately unready candidate was rejected. None returned the broken revision. The controller paused it and the harness restored the healthy specification.
- Pausing the separate control database for 11 seconds caused the proxy to return 503 after evidence expired. The original runtime IDs were still selected after resynchronization. A controller restart also retained the workload marker.
- In one `make wake` trial, 100 concurrent GETs caused one new attempt. The 32 admitted calls succeeded. The other 68 received 503 with `Retry-After`. A follow-up GET confirmed service after 3.941 seconds measured from burst start. This includes the wait for all outcomes and follow-up verification.

## Process recovery and shutdown

A controller crash exposed a gap in shutdown. With the controller gone, the original script returned success while two HTTP replicas and the writer were still running. Rebuilding the echo image then changed its ID, so the agents correctly refused to adopt the old containers.

`make lifecycle` repeats the failure on an isolated stack. Recovering the controller and worker A preserved all three container IDs. A second controller loss followed by shutdown left zero managed containers and no V1 mounts. On the next run a deliberately invalid image record made shutdown fail. Restoring the record and retrying rejoined the missing agent and completed the drain. The experiment uses the same host and intact worker journals throughout.

## Grouping worker reports

Each burst trial used a fresh PostgreSQL store, one loopback gRPC connection and 300 simulated workers. Each worker reported an empty inventory twice, two seconds apart. The one-second deadline includes client-side queuing. Trials alternated individual and grouped commits.

```sh
make bench ARGS="-workers 300 -rounds 2 -mode burst -batch=false"
make bench ARGS="-workers 300 -rounds 2 -mode burst -batch=true"
```

| Trial | Commit mode | Completed / 600 | Deadline misses | Successful RPC p99 | Generator lag p99 |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | Individual | 535 | 65 | 990.922 ms | 5.069 ms |
| 2 | Grouped | 600 | 0 | 88.075 ms | 2.822 ms |
| 3 | Individual | 546 | 54 | 988.032 ms | 8.374 ms |
| 4 | Grouped | 600 | 0 | 85.804 ms | 2.365 ms |

All four trials had zero other errors. A preliminary individual-commit burst had 106 deadline misses out of 600. A staggered run of 100 workers over three rounds with grouping completed 300 of 300 at 50 calls/s and a successful p99 of 5.651 ms.

The experiment isolates the benefit of reducing repeated full-state writes during a burst. The successful-call percentile omits timed-out calls, which is why the completed counts matter. It says little about placement throughput with real inventories, concurrent user edits or a larger fleet. [Load methodology](load.md)

## Placement replay

Run `make compare` with the default seed. The same 327 synthetic jobs arrive on six workers with a four-second retry window. A stranded first attempt has enough aggregate resources but cannot fit on any one worker.

| Policy | First-pass admissions | Stranded | Completed | Deadline misses | Active worker-seconds | Peak copies together |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| First fit | 163 | 85 | 318 | 9 | 571 | 3 |
| Pack | 170 | 59 | 320 | 7 | 566 | 5 |
| Spread | 137 | 105 | 319 | 8 | 562 | 3 |

Packing completed the most work on this trace and concentrated up to five copies of one service on one worker. Compare worker time only at equal completed work and failure exposure. These are simulated reservations, with no cloud billing or CPU utilization measurement.
