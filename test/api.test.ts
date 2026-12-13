/**
 * The public API, frozen at 1.0. A change to this snapshot is a change to
 * what users import: removing or renaming anything here is a major release.
 * Update with `bun test test/api.test.ts --update-snapshots` only on purpose.
 */
import { expect, test } from "bun:test";

const entryPoints = {
  "relay-core": () => import("@riszzav/relay-core"),
  "relay-core/testing": () => import("@riszzav/relay-core/testing"),
  "relay-postgres": () => import("@riszzav/relay-postgres"),
  "relay-prisma": () => import("../packages/relay-prisma/src/index.ts"),
  "relay-sqs": () => import("@riszzav/relay-sqs"),
  "relay-bullmq": () => import("../packages/relay-bullmq/src/index.ts"),
  "relay-webhook": () => import("@riszzav/relay-webhook"),
  "relay-nestjs": () => import("../packages/relay-nestjs/src/index.ts"),
  "relay-otel": () => import("../packages/relay-otel/src/index.ts"),
  "relay-cli": () => import("../packages/relay-cli/src/index.ts"),
};

for (const [name, load] of Object.entries(entryPoints)) {
  test(`public API: ${name}`, async () => {
    const mod = (await load()) as Record<string, unknown>;
    const surface = Object.keys(mod)
      .sort()
      .map((key) => `${key}: ${typeof mod[key]}`);
    expect(surface).toMatchSnapshot();
  });
}

// The single package re-exports the parts unchanged: same names, same values.
const single: Record<string, [string, string]> = {
  ".": ["../packages/relay/src/index.ts", "../packages/relay-core/src/index.ts"],
  "./testing": ["../packages/relay/src/testing.ts", "../packages/relay-core/src/testing.ts"],
  ...Object.fromEntries(
    ["postgres", "prisma", "nestjs", "sqs", "bullmq", "webhook", "otel"].map((part) => [
      `./${part}`,
      [`../packages/relay/src/${part}.ts`, `../packages/relay-${part}/src/index.ts`],
    ]),
  ),
};

for (const [subpath, [entry, part]] of Object.entries(single)) {
  test(`@riszzav/relay${subpath.slice(1)} is relay's ${subpath === "." ? "core" : subpath.slice(2)}`, async () => {
    const [a, b] = (await Promise.all([import(entry), import(part)])) as Record<string, unknown>[];
    expect(Object.keys(a!).sort()).toEqual(Object.keys(b!).sort());
    for (const key of Object.keys(b!)) expect(a![key]).toBe(b![key]);
  });
}
