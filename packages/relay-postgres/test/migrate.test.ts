import { describe, expect, test } from "bun:test";
import { randomBytes } from "node:crypto";
import pg from "pg";
import { migrate } from "../src/migrate.ts";
import { pgTransaction } from "../src/pg.ts";
import { quoteSchema } from "../src/schema.ts";
import { PG_URL, postgresAvailable } from "./harness.ts";

const available = await postgresAvailable();

describe.skipIf(!available)("migrate", () => {
  test("creates the schema once; running again (even concurrently) is a no-op", async () => {
    const pool = new pg.Pool({ connectionString: PG_URL });
    const schema = `m_${randomBytes(4).toString("hex")}`;
    try {
      const results = await Promise.all(
        Array.from({ length: 5 }, () => migrate(pgTransaction(pool), schema)),
      );
      expect(results.map((r) => r.applied.length).sort()).toEqual([0, 0, 0, 0, 1]);
      expect(results.every((r) => r.current === 1)).toBe(true);
      const tables = await pool.query(
        "SELECT table_name FROM information_schema.tables WHERE table_schema = $1 ORDER BY 1",
        [schema],
      );
      expect(tables.rows.map((r) => r.table_name)).toEqual(["inbox", "migrations", "outbox"]);
    } finally {
      await pool.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
      await pool.end();
    }
  });
});

describe("quoteSchema", () => {
  test.each(["relay", "app_events", "_x1"])("accepts %p", (s) => {
    expect(quoteSchema(s)).toBe(`"${s}"`);
  });
  test.each(["Relay", "a-b", 'x"; DROP TABLE y; --', ""])("rejects %p", (s) => {
    expect(() => quoteSchema(s)).toThrow(TypeError);
  });
});
