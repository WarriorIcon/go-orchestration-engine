// Start a loopback-only product endpoint for one local controller.
import { gateway } from "./gateway.ts";

const { OPERATOR_URL, OPERATOR_TOKEN, PRODUCT_TOKEN } = process.env;
if (!OPERATOR_URL || !OPERATOR_TOKEN || !PRODUCT_TOKEN || PRODUCT_TOKEN.length < 24 ||
    OPERATOR_TOKEN === PRODUCT_TOKEN) {
  throw new Error("Set OPERATOR_URL and independent OPERATOR_TOKEN and PRODUCT_TOKEN credentials");
}

const server = gateway(
  new Map([["local", { origin: OPERATOR_URL, token: OPERATOR_TOKEN }]]),
  new Map([[PRODUCT_TOKEN, { id: "local-user", projects: new Set(["local"]) }]]),
);

server.listen(17770, "127.0.0.1", () => console.log("Listening on http://127.0.0.1:17770/graphql"));
for (const signal of ["SIGINT", "SIGTERM"]) {
  process.once(signal, () => server.close());
}
