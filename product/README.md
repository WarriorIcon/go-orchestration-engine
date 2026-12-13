# GraphQL workload adapter

An authenticated member can read one workload and change its replica count. The Go controller owns placement, validation and replay. A scale response confirms the desired generation was saved. Query readiness separately.

## Verify in isolation

From the repository root on Linux or WSL, run the following with Go and Docker installed.

```sh
bash product/run-tests.sh
```

With Node 24, npm and Go installed directly, run `cd product && npm ci --ignore-scripts && npm test`.

The test launches two independent Go HTTP handlers with in-memory stores on ephemeral ports. Each project owns a service named `web`. The test discards one response and repeats the scale, then checks authorization, stale edits and conflicting keys. It needs no active stack or credentials. With no workers attached, the fixture can accept a deployment and still report zero ready copies.

## Run against a local controller

Run `make up` in the repository root first. In a Bash shell with Node 24 installed, start a separate gateway for the local project.

```bash
cd product
npm ci --ignore-scripts
source ../.lab/demo/config
export OPERATOR_URL="http://$API_ADDR" OPERATOR_TOKEN
export PRODUCT_TOKEN="$(openssl rand -hex 24)"
npm start &
```

In that shell, query the product endpoint using the separate product credential.

```bash
curl --silent --show-error http://127.0.0.1:17770/graphql \
  -H "Authorization: Bearer $PRODUCT_TOKEN" \
  -H 'Content-Type: application/json' \
  --data '{"query":"{ workload(projectID: \"local\", name: \"web\") { uid generation tag replicas ready availability reason } }"}'
```

Read `availability` for current coverage and `reason` for the last controller decision. If the store stalls, the last decision may still be `Serving` after both routes expire and availability becomes `Unavailable`. During a surge, `ready` includes healthy copies that are draining or waiting for selection.

Send the following operation to the same endpoint with GraphQL variables. Pass the returned `tag` unchanged, including its quotes. Use the same request ID when retrying the same intent. Use a new request ID when editing a refreshed version. Scaling preserves a paused rollout and its retry budget. A full operator PUT explicitly authorizes a retry. The mutation changes the running demo. Restore its original replica count before a failure drill.

```graphql
mutation Scale($tag: String!, $count: Int!, $request: ID!) {
  scaleWorkload(
    projectID: "local", name: "web", replicas: $count,
    expectedTag: $tag, requestID: $request
  ) { uid generation }
}
```

Bring the background job back with `fg` and stop it with Ctrl+C. The controller stays up until `make down`.

## Authorization and replay

- The host binds a bearer token to a stable caller ID and project memberships. Each project points to a separate loopback controller with its own operator credential. The local launcher configures one member of one project. Tests exercise two controllers and three members.
- Every resolver checks membership before contacting Go, including on retries. The gateway sends the project’s operator token upstream and exposes only an allowlisted status reason to clients.
- The gateway hashes project, caller and request ID into the idempotency key. Go fingerprints the method, target, precondition and body, then stores the receipt with the scale. A replay uses the original receipt even after a newer spec change. The gateway holds no receipt cache.
- A stale edit yields a GraphQL error with `extensions.code` set to `CONFLICT`. A different intent under a previously accepted key yields `KEY_REUSED`. An unknown outcome yields `UNAVAILABLE`. Retry that request unchanged.

This is a loopback exercise with static identity configuration. It assumes trusted controller mappings and one store per project. Sharing a controller across projects would require enforcing tenant identity in the Go API and storage model. An internet-facing deployment would also need managed credentials, TLS, request budgets and limits on GraphQL operation cost.
