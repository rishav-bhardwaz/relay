import type { Transactor } from "@rishav-bhardwaz/relay-core";
import { MIGRATIONS, quoteSchema } from "./schema.js";

export interface MigrateResult {
  applied: number[];
  current: number;
}

/**
 * Bring a schema up to date. Safe to run from every instance at boot: an
 * advisory lock serialises concurrent migrators, and each migration commits
 * with its bookkeeping row or not at all.
 */
export async function migrate(transaction: Transactor, schema = "relay"): Promise<MigrateResult> {
  const s = quoteSchema(schema);
  return transaction(async (tx) => {
    // Select a constant, not the lock function's void result: Prisma's raw
    // query API cannot deserialise a void column.
    await tx.query("SELECT 1 AS locked FROM pg_advisory_xact_lock(hashtext($1))", [
      `relay:migrate:${schema}`,
    ]);
    await tx.query(`CREATE SCHEMA IF NOT EXISTS ${s}`);
    await tx.query(
      `CREATE TABLE IF NOT EXISTS ${s}.migrations (
         version integer PRIMARY KEY,
         name text NOT NULL,
         applied_at timestamptz NOT NULL DEFAULT now()
       )`,
    );
    const rows = await tx.query<{ version: number }>(`SELECT version FROM ${s}.migrations`);
    const done = new Set(rows.map((r) => Number(r.version)));
    const applied: number[] = [];
    for (const migration of MIGRATIONS) {
      if (done.has(migration.version)) continue;
      for (const statement of migration.statements(schema)) await tx.query(statement);
      await tx.query(`INSERT INTO ${s}.migrations (version, name) VALUES ($1, $2)`, [
        migration.version,
        migration.name,
      ]);
      applied.push(migration.version);
    }
    return { applied, current: Math.max(0, ...done, ...applied) };
  });
}
