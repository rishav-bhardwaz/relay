import type { Sql, Transactor } from "@rishav-bhardwaz/relay-core";

/** Anything shaped like a `pg` Client or Pool. No hard dependency on `pg`. */
export interface PgQueryable {
  query(text: string, params?: unknown[]): Promise<{ rows: unknown[] }>;
}

export interface PgPoolLike extends PgQueryable {
  connect(): Promise<PgQueryable & { release(error?: Error | boolean): void }>;
}

/** Adapt a `pg` Pool or Client to relay's Sql. */
export function pgSql(client: PgQueryable): Sql {
  return {
    async query<T>(text: string, params: readonly unknown[] = []) {
      const result = await client.query(text, [...params]);
      return result.rows as T[];
    },
  };
}

/** A Transactor on a `pg` Pool: one client, BEGIN ... COMMIT, ROLLBACK on throw. */
export function pgTransaction(pool: PgPoolLike): Transactor {
  return async (work) => {
    const client = await pool.connect();
    let broken: Error | undefined;
    try {
      await client.query("BEGIN");
      const result = await work(pgSql(client));
      await client.query("COMMIT");
      return result;
    } catch (error) {
      try {
        await client.query("ROLLBACK");
      } catch (rollbackError) {
        broken = rollbackError as Error; // do not return a client in an unknown state
      }
      throw error;
    } finally {
      client.release(broken);
    }
  };
}
