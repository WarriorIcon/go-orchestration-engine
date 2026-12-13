// Translate project-authorized GraphQL operations to the Go workload API.
import { createHash } from "node:crypto";
import { createServer } from "node:http";
import { buildSchema, graphql, GraphQLError } from "graphql";

export type Controller = { origin: string; token: string };
export type Caller = { id: string; projects: ReadonlySet<string> };
type Target = { projectID: string; name: string };
type Scale = Target & { replicas: number; expectedTag: string; requestID: string };

const schema = buildSchema(`
  type Workload {
    uid: ID!
    generation: Int!
    tag: String!
    replicas: Int!
    ready: Int!
    availability: String!
    "Most recent controller decision, which can outlive the readiness evidence."
    reason: String!
  }
  type Acceptance { uid: ID!, generation: Int! }
  type Query {
    workload(projectID: ID!, name: String!): Workload!
  }
  type Mutation {
    scaleWorkload(projectID: ID!, name: String!, replicas: Int!,
                  expectedTag: String!, requestID: ID!): Acceptance!
  }
`);

function failure(code: string, message: string): never {
  throw new GraphQLError(message, { extensions: { code } });
}

// Do not expose operator details such as node IDs or internal probe errors.
const reasons = new Set([
  "Ready", "Serving", "Starting", "Blocked", "Pending", "Paused", "Sleeping",
  "Stopped", "Rolling", "Retiring", "Backoff",
]);

async function invoke(target: Controller, suffix: string, init: RequestInit) {
  try {
    const response = await fetch(target.origin + "/v1/workloads/" + suffix, {
      ...init,
      headers: { ...init.headers, authorization: "Bearer " + target.token },
      signal: AbortSignal.timeout(3000),
      redirect: "error",
    });
    if (!response.ok) {
      await response.body?.cancel();
      switch (response.status) {
        case 404: failure("NOT_FOUND", "Workload not found");
        case 409: failure("KEY_REUSED", "Request ID already used for another operation");
        case 412: failure("CONFLICT", "Refresh the workload before retrying");
        case 400: failure("INVALID_INPUT", "Invalid workload request");
      }
      failure("UNAVAILABLE", "Cannot confirm the result. Retry with the same request ID");
    }
    return await response.json() as Record<string, unknown>;
  } catch (error) {
    if (error instanceof GraphQLError) throw error;
    failure("UNAVAILABLE", "Cannot confirm the result. Retry with the same request ID");
  }
}

function resolvers(caller: Caller, controllers: ReadonlyMap<string, Controller>) {
  function authorize({ projectID, name }: Target) {
    const target = controllers.get(projectID);
    if (!target || !caller.projects.has(projectID)) failure("FORBIDDEN", "Access denied");
    if (!/^[a-z][a-z0-9-]{0,62}$/.test(name)) failure("INVALID_INPUT", "Invalid workload name");
    return target;
  }
  return {
    async workload(input: Target) {
      const target = authorize(input);
      const data = await invoke(target, input.name + "/status", {});
      const reason = String(data.Reason).split(":")[0];
      return {
        uid: data.UID, generation: data.Generation, tag: data.Tag,
        replicas: (data.Spec as { replicas: number }).replicas, ready: data.Ready,
        availability: data.Availability,
        reason: reasons.has(reason) ? reason : "Unknown",
      };
    },
    async scaleWorkload(input: Scale) {
      const target = authorize(input);
      if (input.requestID.length < 1 || input.requestID.length > 128 ||
          !/^"u[a-f0-9]+-g[1-9][0-9]*"$/.test(input.expectedTag)) {
        failure("INVALID_INPUT", "Supply a request ID and the quoted tag returned by workload");
      }
      // Different input under the same scoped key must reach Go as a conflict.
      const key = createHash("sha256")
        .update(JSON.stringify([input.projectID, caller.id, input.requestID])).digest("hex");
      const data = await invoke(target, input.name + "/scale", {
        method: "PATCH",
        headers: {
          "content-type": "application/json", "if-match": input.expectedTag,
          "idempotency-key": "graphql-" + key,
        },
        body: JSON.stringify({ replicas: input.replicas }),
      });
      return { uid: data.UID, generation: data.Generation };
    },
  };
}

// Each controller owns one project. The mapping and membership are supplied
// by the host application, never accepted from GraphQL variables.
export function gateway(controllers: ReadonlyMap<string, Controller>, callers: ReadonlyMap<string, Caller>) {
  const origins = new Set<string>();
  for (const target of controllers.values()) {
    const url = new URL(target.origin);
    if (url.protocol !== "http:" || url.hostname !== "127.0.0.1" ||
        target.origin !== url.origin || !target.token || origins.has(url.origin)) {
      throw new Error("Every project needs a distinct local controller origin and token");
    }
    origins.add(url.origin);
  }

  return createServer({ requestTimeout: 5000, headersTimeout: 3000 }, async (req, res) => {
    res.setHeader("cache-control", "no-store");
    if (req.method !== "POST" || req.url !== "/graphql") return res.writeHead(404).end();
    const token = /^Bearer (\S+)$/.exec(req.headers.authorization ?? "")?.[1];
    const caller = token && callers.get(token);
    if (!caller) return res.writeHead(401).end();
    if (req.headers["content-type"]?.split(";")[0] !== "application/json") {
      return res.writeHead(415).end();
    }
    try {
      const chunks: Buffer[] = [];
      let length = 0;
      for await (const chunk of req) {
        length += chunk.length;
        if (length > 16384) return res.writeHead(413).end();
        chunks.push(chunk);
      }
      const input = JSON.parse(Buffer.concat(chunks).toString("utf8"));
      if (typeof input.query !== "string") return res.writeHead(400).end();
      const result = await graphql({
        schema, source: input.query, variableValues: input.variables,
        operationName: input.operationName, rootValue: resolvers(caller, controllers),
      });
      res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify(result));
    } catch {
      res.writeHead(400).end();
    }
  });
}
