import { parseArgs } from "node:util";
import type { DeadLetter, Sql, Transactor } from "@rishav-bhardwaz/relay-core";
import {
  MIGRATIONS,
  migrate,
  PostgresInbox,
  PostgresOutboxStore,
  quoteSchema,
} from "@rishav-bhardwaz/relay-postgres";
import { parseDuration } from "./duration.js";

export const USAGE = `relay - operate a relay outbox on Postgres

usage: relay <command> [options]

commands:
  migrate                     create or upgrade the relay schema
  sql                         print the migration SQL (for Prisma Migrate and friends)
  stats                       pending, lag, in flight, dead
  dead list                   show dead letters      [--type T] [--limit N]
  dead replay                 retry dead letters     [--type T] [--id ID ...] [--limit N] [--dry-run]
  purge                       delete old rows        [--delivered 7d] [--inbox 14d]

options:
  --url URL        Postgres URL (default: $RELAY_DATABASE_URL or $DATABASE_URL)
  --schema NAME    relay schema (default: relay)
  --json           machine-readable output
`;

export interface Io {
  out: (line: string) => void;
  err: (line: string) => void;
}

export interface Database {
  sql: Sql;
  transaction: Transactor;
  close(): Promise<void>;
}

export type Connect = (url: string) => Promise<Database>;

const OPTIONS = {
  url: { type: "string" },
  schema: { type: "string", default: "relay" },
  json: { type: "boolean", default: false },
  type: { type: "string" },
  id: { type: "string", multiple: true },
  limit: { type: "string" },
  "dry-run": { type: "boolean", default: false },
  delivered: { type: "string" },
  inbox: { type: "string" },
  help: { type: "boolean", short: "h", default: false },
} as const;

/** Run one CLI invocation. Returns the exit code; never calls process.exit. */
export async function run(
  argv: string[],
  io: Io,
  connect: Connect,
  env = process.env,
): Promise<number> {
  let parsed: ReturnType<typeof parseArgs<{ options: typeof OPTIONS; allowPositionals: true }>>;
  try {
    parsed = parseArgs({ args: argv, options: OPTIONS, allowPositionals: true });
  } catch (error) {
    io.err(`${(error as Error).message}\n\n${USAGE}`);
    return 2;
  }
  const { values: o, positionals } = parsed;
  const command = positionals.join(" ");
  if (o.help || command === "" || command === "help") {
    io.out(USAGE);
    return command === "" && !o.help ? 2 : 0;
  }
  const schema = o.schema;
  try {
    quoteSchema(schema);
  } catch (error) {
    io.err((error as Error).message);
    return 2;
  }

  if (command === "sql") {
    for (const migration of MIGRATIONS) {
      io.out(`-- relay migration ${migration.version}: ${migration.name}`);
      io.out(`CREATE SCHEMA IF NOT EXISTS "${schema}";`);
      for (const statement of migration.statements(schema)) io.out(`${statement.trim()};\n`);
    }
    return 0;
  }

  const known = ["migrate", "stats", "dead list", "dead replay", "purge"];
  if (!known.includes(command)) {
    io.err(`unknown command '${command}'\n\n${USAGE}`);
    return 2;
  }

  const url = o.url ?? env.RELAY_DATABASE_URL ?? env.DATABASE_URL;
  if (!url) {
    io.err("no database: pass --url or set RELAY_DATABASE_URL / DATABASE_URL");
    return 2;
  }
  const db = await connect(url);
  try {
    const store = new PostgresOutboxStore({ sql: db.sql, schema });
    const limit = o.limit === undefined ? undefined : Number(o.limit);
    if (limit !== undefined && !(Number.isInteger(limit) && limit > 0)) {
      io.err("--limit must be a positive integer");
      return 2;
    }
    const filter = {
      ...(o.type ? { type: o.type } : {}),
      ...(o.id ? { ids: o.id } : {}),
      ...(limit ? { limit } : {}),
    };

    switch (command) {
      case "migrate": {
        const result = await migrate(db.transaction, schema);
        io.out(
          o.json
            ? JSON.stringify(result)
            : result.applied.length
              ? `applied ${result.applied.join(", ")}; schema "${schema}" at version ${result.current}`
              : `schema "${schema}" already at version ${result.current}`,
        );
        return 0;
      }
      case "stats": {
        const stats = await store.stats();
        if (o.json) io.out(JSON.stringify(stats));
        else {
          io.out(`pending     ${stats.pending}`);
          io.out(`lag         ${stats.oldestPendingSeconds.toFixed(1)}s`);
          io.out(`in flight   ${stats.inFlight}`);
          io.out(`dead        ${stats.dead}`);
        }
        return stats.dead > 0 ? 1 : 0; // non-zero lets a cron alert on dead letters
      }
      case "dead list": {
        const dead = await store.deadLetters(filter);
        if (o.json) io.out(JSON.stringify(dead));
        else if (dead.length === 0) io.out("no dead letters");
        else for (const d of dead) io.out(formatDead(d));
        return 0;
      }
      case "dead replay": {
        if (o["dry-run"]) {
          const dead = await store.deadLetters({ ...filter, limit: filter.limit ?? 10_000 });
          io.out(`would replay ${dead.length} message(s)`);
          return 0;
        }
        const count = await store.replay(filter);
        io.out(o.json ? JSON.stringify({ replayed: count }) : `replayed ${count} message(s)`);
        return 0;
      }
      case "purge": {
        if (!o.delivered && !o.inbox) {
          io.err("purge needs --delivered and/or --inbox, e.g. --delivered 7d --inbox 14d");
          return 2;
        }
        const now = Date.now();
        const result: Record<string, number> = {};
        if (o.delivered) {
          result.delivered = await store.purgeDelivered(new Date(now - parseDuration(o.delivered)));
        }
        if (o.inbox) {
          const inbox = new PostgresInbox({ schema, sql: db.sql });
          result.inbox = await inbox.purge(new Date(now - parseDuration(o.inbox)));
        }
        io.out(
          o.json
            ? JSON.stringify(result)
            : Object.entries(result)
                .map(([k, v]) => `${k}: ${v} removed`)
                .join("\n"),
        );
        return 0;
      }
    }
    return 2;
  } catch (error) {
    io.err(`relay ${command}: ${(error as Error).message}`);
    return 1;
  } finally {
    await db.close();
  }
}

function formatDead(d: DeadLetter): string {
  const when = d.failedAt.toISOString().replace("T", " ").slice(0, 19);
  return `${d.envelope.id}  ${d.envelope.type}  key=${d.envelope.key ?? "-"}  attempts=${d.attempts}  ${when}\n    ${d.lastError ?? ""}`;
}
