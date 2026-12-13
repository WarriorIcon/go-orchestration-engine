# Go Orchestration Engine

Go Orchestration Engine is a **single-host container orchestrator written in Go**. It schedules Docker containers, routes HTTP requests to healthy replicas, and keeps a PostgreSQL volume assigned to one writer.

## Quick start

Run `make up` to start a local controller, three worker processes, and a dashboard. On the first run, the workers launch two HTTP echo replicas and one PostgreSQL writer. The controller stores its own state in a separate PostgreSQL database.

Use Linux or Ubuntu on WSL 2 with Go 1.26+, Docker Engine, Compose v2+, Bash, Make, curl, OpenSSL, Python 3 and util-linux. [Only have Go? Run the simulator.](#run-without-docker)

With Docker running, open a terminal at the repository root on a Linux filesystem.

```sh
make up
```

When the terminal shows `web` as `Serving` and `db` as `Ready`, open the two URLs it prints. Run `make status` to see them again.

- **Dashboard** shows worker capacity, workload placement and recent decisions. Sign in as `operator` using the `OPERATOR_TOKEN` value in `.lab/demo/config` as the password. Keep that file private.
- **Echo** returns the identity and revision of the replica that handled your request. Refresh to see which replica responds.

## Watch the engine recover from a lost connection

Keep the dashboard open and run the failure drill.

```sh
make demo
```

Worker A stops reporting over gRPC while its containers keep running. The controller replaces the missing web replica but leaves the database volume with A. An independent SQL client **commits a row to the original writer during the outage**, showing why starting a second writer would be unsafe.

![The control connection to A has failed. Two web replicas on B serve requests while the controller retains the original writer on A.](docs/dashboard.png)

*Captured during a live partition drill. A still has its CPU and memory reserved. Its old web copy has a pending stop request. The writer shows `Unknown` because the controller cannot verify its readiness while SQL writes continue.*

The drill checks HTTP traffic throughout the outage, confirms the original writer returns with the same runtime ID, then restarts it and verifies both the pre-outage and mid-outage writes. The echo service has no database dependency.

When you're done, run `make down`. It stops the demo and retains both database volumes and the worker journals for the next run.

## Run without Docker

With Go 1.26 or later, replay the same outage in a deterministic simulation. It uses the live controller's placement and reconciliation code.

```sh
go run ./cmd/sim
go run ./cmd/sim -policy spread
```

Watch the route disappear at six seconds and the replacement decision at ten. Packing puts the new replica beside its surviving peer on B. Spreading chooses C. Losing B next would leave one reachable copy with spreading and zero with packing.

## Experiments

Run the live experiments on a trusted development machine with Docker access and free loopback ports. The race tests also require GCC and libc development headers.

| Command | What to look for |
| --- | --- |
| `make test` | Formatting, dependency checks, vet, uncached race tests and an isolated Docker suite. Includes a control database interruption and controller restart. |
| `make lifecycle` | Recover a missing controller and worker in an isolated stack, check that runtime IDs survive, then verify shutdown and retry after a failed drain. |
| `make compare` | Three scheduling policies on the same seeded workload trace. Compare deadline misses and placement concentration. |
| `make rollout` | With the demo running, roll a healthy revision, reject a failing candidate under traffic and restore the healthy specification. |
| `make wake` | With the demo running, leave HTTP idle for a minute. Send 100 requests to one sleeping service and account for each response. |
| `make bench` | Measure authenticated gRPC reports with a disposable PostgreSQL database. [Compare individual and grouped commits](docs/load.md). |
| `make product` | Type-check the [GraphQL adapter](product/README.md) and test it against two isolated Go operator APIs. |
| `make vm` | Recover a lost create reply and a late VM boot with a [simulated provider](docs/vm.md). |

## What the tests found

In two local burst trials of 600 worker reports each, individual commits missed 65 and 54 deadlines. Grouping queued reports completed all 600 calls in both repeats. Successful-call p99 fell from roughly 990 ms to under 90 ms. These runs used empty inventories and one client connection. [Results and reproduction steps](docs/results.md) include the failure counts and limits.

## Design boundaries

This is a single-controller experiment. All agents share one daemon and one physical failure domain. Losing the controller interrupts the embedded proxy. An unreachable writer stays pinned indefinitely without proof of a safe stop. The [infrastructure example](zarf/gcp/README.md) validates an immutable worker host configuration offline. Running a multi-host deployment would also require remote identity, routing and storage fencing.

- [Architecture and protocol](docs/architecture.md) · [Engineering requirements](docs/requirements.md) · [Decisions and trade-offs](docs/decisions.md)
- [Operator runbook and API](docs/runbook.md) · [Contributing](CONTRIBUTING.md)
