// Drive two real Go HTTP handlers through the GraphQL transport without touching the interactive cluster.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import type { AddressInfo } from "node:net";
import { createInterface } from "node:readline";
import test from "node:test";
import { gateway, type Controller } from "./gateway.ts";

const query = `query ($project: ID!) {
  workload(projectID: $project, name: "web") { uid generation tag replicas ready availability reason }
}`;
const mutation = `mutation ($project: ID!, $n: Int!, $tag: String!, $request: ID!) {
  scaleWorkload(projectID: $project, name: "web", replicas: $n,
                 expectedTag: $tag, requestID: $request) { uid generation }
}`;

test("membership is checked before reads, conditional scale and replay", { timeout: 60000 }, async (t) => {
  const binary = process.env.GO_API_FIXTURE;
  const backend = binary ? spawn(binary) : spawn("go", ["run", "./fixture"]);
  backend.stderr.pipe(process.stderr);
  const exited = once(backend, "exit");
  t.after(async () => {
    backend.stdin.end();
    const [code] = await exited;
    assert.equal(code, 0);
  });
  const lines = createInterface({ input: backend.stdout });
  const first = await Promise.race([once(lines, "line"), exited]);
  assert.equal(typeof first[0], "string", "Go fixture exited before announcing its endpoints");
  const projects: Record<string, Controller> = JSON.parse(first[0]);
  for (const project of Object.values(projects)) {
    const response = await fetch(project.origin + "/v1/workloads/web", {
      method: "PUT",
      headers: {
        authorization: "Bearer " + project.token,
        "idempotency-key": "seed", "if-none-match": "*", "content-type": "application/json",
      },
      body: JSON.stringify({ kind: "web", revision: "v1", replicas: 2, cpu: 500, memory: 512 }),
    });
    assert.equal(response.status, 201);
    await response.body?.cancel();
  }

  const server = gateway(new Map(Object.entries(projects)), new Map([
    ["alice", { id: "alice", projects: new Set(["north"]) }],
    ["bob", { id: "bob", projects: new Set(["south"]) }],
    ["carol", { id: "carol", projects: new Set(["north", "south"]) }],
  ]));
  server.listen(0, "127.0.0.1");
  t.after(() => { server.close(); server.closeAllConnections(); });
  await once(server, "listening");
  const url = "http://127.0.0.1:" + (server.address() as AddressInfo).port + "/graphql";
  const call = async (token: string, operation: string, variables: object) => {
    const response = await fetch(url, {
      method: "POST", headers: { authorization: "Bearer " + token, "content-type": "application/json" },
      body: JSON.stringify({ query: operation, variables }),
    });
    assert.equal(response.status, 200);
    const raw = await response.text();
    assert.doesNotMatch(raw, /Assignments|RuntimeID|Session|127\.0\.0\.1/);
    return JSON.parse(raw);
  };
  const read = async (caller: string, project: string) => (await call(caller, query, { project })).data.workload;
  await t.test("no anonymous access or project crossover", async () => {
    assert.equal((await fetch(url, { method: "POST" })).status, 401);
    const denied = await call("alice", query, { project: "south" });
    assert.equal(denied.errors[0].extensions.code, "FORBIDDEN");
    assert.notEqual((await read("alice", "north")).uid, (await read("bob", "south")).uid);
  });
  const before = await read("alice", "north");
  assert.equal(before.generation, 1);
  assert.equal(before.replicas, 2);
  assert.equal(before.ready, 0);
  assert.equal(before.availability, "Unavailable");
  assert.equal(before.reason, "Pending");
  const scale = { project: "north", n: 1, tag: before.tag, request: "r1" };
  await t.test("lost acknowledgment returns one accepted generation", async () => {
    await call("alice", mutation, scale); // Intentionally discard the first result.
    const replay = await call("alice", mutation, scale);
    assert.deepEqual(replay.data.scaleWorkload, { uid: before.uid, generation: 2 });
    const after = await read("alice", "north");
    assert.equal(after.replicas, 1);
    assert.equal(after.generation, 2);
    assert.equal((await read("bob", "south")).replicas, 2);
  });
  await t.test("deny replay to non-members and distinguish stale edits from key conflicts", async () => {
    for (const [token, input, code] of [
      ["bob", scale, "FORBIDDEN"],
      ["carol", scale, "CONFLICT"],
      ["alice", { ...scale, request: "r2" }, "CONFLICT"],
      ["alice", { ...scale, n: 2 }, "KEY_REUSED"],
    ] as const) {
      const result = await call(token, mutation, input);
      assert.equal(result.errors[0].extensions.code, code);
    }
    const south = await read("bob", "south");
    const accepted = await call("bob", mutation, { ...scale, project: "south", tag: south.tag });
    assert.equal(accepted.data.scaleWorkload.uid, south.uid);
    assert.equal((await read("alice", "north")).generation, 2);
  });
});
