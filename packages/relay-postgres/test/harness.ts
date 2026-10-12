import { afterAll, beforeAll } from "bun:test";
import { randomBytes } from "node:crypto";
import { Outbox, type Sql } from "@rishav-bhardwaz/relay-core";
import pg from "pg";
import { migrate } from "../src/migrate.ts";
import { pgSql, pgTransaction } from "../src/pg.ts";
import { PostgresInbox, PostgresOutboxStore } from "../src/store.ts";

export const PG_URL = process.env.RELAY_TEST_PG_URL!;

/** Is a test Postgres reachable? Suites skip, loudly, when it is not. */
export async function postgresAvailable(): Promise<boolean> {
  const client = new pg.Client({ connectionString: PG_URL, connectionTimeoutMillis: 1_500 });
  try {
    await client.connect();
    await client.end();
    return true;
  } catch {
    console.warn(`[relay] Postgres not reachable at ${PG_URL} - run \`bun run infra:up\``);
    return false;
  }
}

/**
 * A fresh schema per test file, dropped afterwards. Everything a test needs,
 * wired the way an application would wire it.
 */
export function usePostgres() {
  const schema = `t_${randomBytes(5).toString("hex")}`;
  const pool = new pg.Pool({ connectionString: PG_URL, max: 20 });
  const sql: Sql = pgSql(pool);
  const transaction = pgTransaction(pool);
  const store = new PostgresOutboxStore({ sql, schema });
  const inbox = new PostgresInbox({ schema, sql });
  const outbox = new Outbox({ store });

  beforeAll(async () => {
    await migrate(transaction, schema);
  });
  afterAll(async () => {
    await pool.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
    await pool.end();
  });

  return {
    schema,
    pool,
    sql,
    transaction,
    store,
    inbox,
    outbox,
    /** Truncate between tests that need a clean table. */
    reset: () => pool.query(`TRUNCATE "${schema}".outbox, "${schema}".inbox`),
    rows: (where = "true") =>
      pool
        .query(`SELECT * FROM "${schema}".outbox WHERE ${where} ORDER BY id`)
        .then((r) => r.rows as Record<string, unknown>[]),
  };
}
