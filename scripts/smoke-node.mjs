// Loads every built package under plain Node - no Bun, no TypeScript - and
// runs a publish through the in-memory store. CI runs it on each supported Node.
import { readdirSync } from "node:fs";
import { pathToFileURL } from "node:url";

const root = new URL("../packages/", import.meta.url);
for (const pkg of readdirSync(root)) {
  const mod = await import(pathToFileURL(`${root.pathname}${pkg}/dist/index.js`).href);
  console.log(`${pkg.padEnd(16)} ${Object.keys(mod).length} exports`);
}

// The single package's subpaths that need no optional framework.
for (const sub of ["testing", "postgres", "webhook"]) {
  await import(pathToFileURL(`${root.pathname}relay/dist/${sub}.js`).href);
}

const core = await import(pathToFileURL(`${root.pathname}relay-core/dist/index.js`).href);
const testing = await import(pathToFileURL(`${root.pathname}relay-core/dist/testing.js`).href);
const { z } = await import("zod");
const Ping = core.defineEvent("smoke.ping", 1, z.object({ n: z.number() }));
const store = new testing.MemoryOutboxStore();
const transport = new testing.MemoryTransport();
await testing.memoryTransaction((tx) => new core.Outbox({ store }).publish(tx, Ping, { n: 1 }));
await new core.RelayWorker({ store, transport }).tick();
if (transport.sent.length !== 1) throw new Error("smoke: nothing delivered");
console.log(`node ${process.version}: published and delivered ${transport.sent[0].type}`);
