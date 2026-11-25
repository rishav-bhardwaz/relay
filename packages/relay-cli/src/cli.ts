#!/usr/bin/env node
import { pgSql, pgTransaction } from "@rishav-bhardwaz/relay-postgres";
import pg from "pg";
import { type Connect, run } from "./commands.js";

const connect: Connect = async (url) => {
  const pool = new pg.Pool({ connectionString: url, max: 2 });
  return { sql: pgSql(pool), transaction: pgTransaction(pool), close: () => pool.end() };
};

process.exitCode = await run(
  process.argv.slice(2),
  { out: (line) => console.log(line), err: (line) => console.error(line) },
  connect,
);
