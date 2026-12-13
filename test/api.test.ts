/**
 * The public API, frozen at 1.0. A change to this snapshot is a change to
 * what users import: removing or renaming anything here is a major release.
 * Update with `bun test test/api.test.ts --update-snapshots` only on purpose.
 */
import { expect, test } from "bun:test";

const entryPoints = {
  "relay-core": () => import("@rishav-bhardwaz/relay-core"),
  "relay-core/testing": () => import("@rishav-bhardwaz/relay-core/testing"),
  "relay-postgres": () => import("@rishav-bhardwaz/relay-postgres"),
  "relay-prisma": () => import("../packages/relay-prisma/src/index.ts"),
  "relay-sqs": () => import("@rishav-bhardwaz/relay-sqs"),
  "relay-bullmq": () => import("../packages/relay-bullmq/src/index.ts"),
  "relay-webhook": () => import("@rishav-bhardwaz/relay-webhook"),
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
