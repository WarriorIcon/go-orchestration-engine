# Working on Go Orchestration Engine

Begin with one observable behavior and a regression test that distinguishes the old outcome from the intended one. The [architecture](docs/architecture.md) follows a request through the controller. The [decisions](docs/decisions.md) record constraints and reasons to revisit them.

| Change | Owner | Review question |
| --- | --- | --- |
| Startup, wiring and shutdown | `cmd/<program>` | Who cancels each goroutine and waits for it? |
| Desired and observed state | `internal/cluster` | Which identity and version make this fact authoritative? |
| Choosing a worker | `internal/scheduler` | Can a preference bypass a hard constraint? |
| Lifecycle transitions | `internal/controller` | Does a reordered event change the result? |
| Transactions and snapshots | `internal/postgres` | Can a reader observe a decision before commit? |
| Worker protocol | `api/worker/v1` and `internal/rpc` | Can a retry renew stale evidence? |
| Runtime effects | `internal/worker` and `internal/docker` | How does a lost runtime reply recover the same identity? |
| Operator and serving paths | `internal/httpapi` and `internal/edge` | Can an obsolete attempt receive new traffic? |
| Scenarios and acceptance tests | `internal/drill` and `integration/` | What independent observation could disprove the result? |
| Deployment and automation | `zarf/` | Does cleanup preserve unrelated workloads and retained data? |

Use one Go module, capability-based package names and standard initialisms such as ID and URL. Start with concrete values. Define a small interface in the consuming package when there is behavior to substitute. Keep pure decisions separate from transport, SQL and runtime calls.

Introduce each handwritten Go file with one sentence describing its responsibility. In tests, name the behavior being checked. Keep one package comment directly above the declaration and a blank line before the declaration in other files. Preserve build tags, shebangs and Dockerfile directives. Regenerate bindings with `make generate` on Linux amd64. Reserve retired field numbers and names.

## Before a pull request

1. Add focused tests next to the behavior. Use explicit times for scheduling and a fake runtime for ambiguous outcomes. Keep cross-process tests behind the integration build tag.
2. Run `make unit` to check formatting, module integrity, the dependency graph, vet and uncached race tests. Run `make test` for the isolated Docker suite and `make lifecycle` for process recovery and shutdown.
3. Run `make product` for GraphQL changes. See [infrastructure checks](zarf/gcp/README.md) before changing host provisioning. For load-sensitive changes include both failure counts and timing under the same offered load.
4. Review `git status --short --untracked-files=all` and the staged diff. Keep generated bindings, `go.sum` and dependency lockfiles together with their inputs. Exclude runtime state, secrets, provider plans and raw test artifacts.
