import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { randomBytes } from "node:crypto";
import { defineEvent, Outbox } from "@rishav-bhardwaz/relay-core";
import { PostgresOutboxStore, pgSql, pgTransaction } from "@rishav-bhardwaz/relay-postgres";
import pg from "pg";
import { z } from "zod";
import { type Connect, run } from "../src/commands.ts";
import { parseDuration } from "../src/duration.ts";

const url = process.env.RELAY_TEST_PG_URL!;
const available = await new pg.Client({ connectionString: url, connectionTimeoutMillis: 1_500 })
  .connect()
  .then(async (c) => {
    await c.end();
    return true;
  })
  .catch(() => false);

function capture() {
  const out: string[] = [];
  const err: string[] = [];
  return { io: { out: (l: string) => out.push(l), err: (l: string) => err.push(l) }, out, err };
}

const connect: Connect = async (u) => {
  const pool = new pg.Pool({ connectionString: u, max: 2 });
  return { sql: pgSql(pool), transaction: pgTransaction(pool), close: () => pool.end() };
};

describe("relay CLI without a database", () => {
  test("help and usage errors", async () => {
    const c = capture();
    expect(await run(["--help"], c.io, connect, {})).toBe(0);
    expect(c.out.join("")).toContain("dead replay");
    expect(await run([], capture().io, connect, {})).toBe(2);
    expect(await run(["frobnicate"], capture().io, connect, { DATABASE_URL: "x" })).toBe(2);
    const noUrl = capture();
    expect(await run(["stats"], noUrl.io, connect, {})).toBe(2);
    expect(noUrl.err[0]).toContain("RELAY_DATABASE_URL");
    expect(await run(["stats", "--schema", "Bad-Name"], capture().io, connect, {})).toBe(2);
  });

  test("sql prints runnable statements for a chosen schema", async () => {
    const c = capture();
    expect(await run(["sql", "--schema", "events"], c.io, connect, {})).toBe(0);
    const sql = c.out.join("\n");
    expect(sql).toContain('CREATE TABLE "events".outbox');
    expect(sql).toContain("FOR EACH STATEMENT");
  });

  test("durations", () => {
    expect(parseDuration("90s")).toBe(90_000);
    expect(parseDuration("7d")).toBe(604_800_000);
    expect(() => parseDuration("7 days")).toThrow("duration");
  });
});

describe.skipIf(!available)("relay CLI against Postgres", () => {
  const schema = `c_${randomBytes(4).toString("hex")}`;
  const pool = new pg.Pool({ connectionString: url });
  const store = new PostgresOutboxStore({ sql: pgSql(pool), schema });
  const Event = defineEvent("audit.logged", 1, z.object({ n: z.number() }));
  const cli = (...args: string[]) => {
    const c = capture();
    return run([...args, "--url", url, "--schema", schema], c.io, connect, {}).then((code) => ({
      code,
      ...c,
    }));
  };
  afterAll(async () => {
    await pool.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
    await pool.end();
  });

  beforeAll(async () => {
    expect((await cli("migrate")).out[0]).toContain("applied 1");
    expect((await cli("migrate")).out[0]).toContain("already at version 1");
    const outbox = new Outbox({ store });
    await pgTransaction(pool)((tx) =>
      outbox.publishMany(
        tx,
        [1, 2, 3].map((n) => ({ event: Event, payload: { n } })),
      ),
    );
    const claimed = await store.claim("w", 2, 30_000);
    for (const m of claimed)
      await store.fail("w", m.envelope.id, `HTTP 500 #${m.envelope.payload}`, null);
  });

  test("stats exits 1 while there are dead letters", async () => {
    const { code, out } = await cli("stats", "--json");
    expect(code).toBe(1);
    expect(JSON.parse(out[0]!)).toMatchObject({ pending: 1, dead: 2 });
  });

  test("dead list shows the error; replay --dry-run changes nothing; replay does", async () => {
    const list = await cli("dead", "list");
    expect(list.out.join("\n")).toContain("audit.logged@v1");
    expect(list.out.join("\n")).toContain("HTTP 500");
    expect((await cli("dead", "replay", "--dry-run")).out[0]).toBe("would replay 2 message(s)");
    expect((await store.stats()).dead).toBe(2);
    expect((await cli("dead", "replay", "--limit", "1")).out[0]).toBe("replayed 1 message(s)");
    expect((await cli("dead", "replay", "--type", "audit.logged@v1")).out[0]).toBe(
      "replayed 1 message(s)",
    );
    expect((await cli("stats")).code).toBe(0);
  });

  test("purge needs a target and reports what it removed", async () => {
    expect((await cli("purge")).code).toBe(2);
    const { code, out } = await cli("purge", "--delivered", "7d", "--inbox", "14d", "--json");
    expect(code).toBe(0);
    expect(JSON.parse(out[0]!)).toEqual({ delivered: 0, inbox: 0 });
  });

  test("bad --limit is a usage error", async () => {
    expect((await cli("dead", "list", "--limit", "zero")).code).toBe(2);
  });
});
