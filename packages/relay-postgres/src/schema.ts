/** Postgres identifiers relay creates are quoted; the schema name is validated first. */
export function quoteSchema(schema: string): string {
  if (!/^[a-z_][a-z0-9_]{0,62}$/.test(schema)) {
    throw new TypeError(`schema '${schema}' must be a lowercase identifier`);
  }
  return `"${schema}"`;
}

/** The NOTIFY channel a schema's outbox announces new rows on. */
export function notifyChannel(schema: string): string {
  return `${schema}_outbox`;
}

export interface Migration {
  version: number;
  name: string;
  /** Run one by one - Prisma and pooled drivers reject multi-statement strings. */
  statements(schema: string): string[];
}

export const MIGRATIONS: readonly Migration[] = [
  {
    version: 1,
    name: "outbox and inbox",
    statements: (schema) => {
      const s = quoteSchema(schema);
      return [
        `CREATE TABLE ${s}.outbox (
          id           uuid PRIMARY KEY,
          type         text        NOT NULL,
          key          text,
          payload      jsonb       NOT NULL,
          headers      jsonb       NOT NULL DEFAULT '{}'::jsonb,
          occurred_at  timestamptz NOT NULL,
          dedupe_key   text,
          status       text        NOT NULL DEFAULT 'pending'
                                   CHECK (status IN ('pending', 'delivered', 'dead')),
          attempts     integer     NOT NULL DEFAULT 0,
          available_at timestamptz NOT NULL DEFAULT now(),
          locked_by    text,
          locked_until timestamptz,
          last_error   text,
          created_at   timestamptz NOT NULL DEFAULT now(),
          updated_at   timestamptz NOT NULL DEFAULT now(),
          delivered_at timestamptz
        )`,
        // Partial indexes: each serves one query and stays small, because
        // delivered rows - the bulk of the table - are in none but the last.
        `CREATE UNIQUE INDEX outbox_dedupe_key ON ${s}.outbox (dedupe_key) WHERE dedupe_key IS NOT NULL`,
        `CREATE INDEX outbox_due ON ${s}.outbox (available_at, id) WHERE status = 'pending'`,
        `CREATE INDEX outbox_key_head ON ${s}.outbox (key, id) WHERE status = 'pending' AND key IS NOT NULL`,
        `CREATE INDEX outbox_dead ON ${s}.outbox (type, updated_at) WHERE status = 'dead'`,
        `CREATE INDEX outbox_delivered ON ${s}.outbox (delivered_at) WHERE status = 'delivered'`,
        `CREATE TABLE ${s}.inbox (
          consumer     text        NOT NULL,
          message_id   uuid        NOT NULL,
          type         text        NOT NULL,
          processed_at timestamptz NOT NULL DEFAULT now(),
          PRIMARY KEY (consumer, message_id)
        )`,
        `CREATE INDEX inbox_processed_at ON ${s}.inbox (processed_at)`,
        // One NOTIFY per inserting statement, sent at commit - never for a
        // rolled-back publish, and collapsed when a transaction inserts a lot.
        `CREATE FUNCTION ${s}.notify_outbox() RETURNS trigger LANGUAGE plpgsql AS $fn$
         BEGIN
           PERFORM pg_notify('${notifyChannel(schema)}', '');
           RETURN NULL;
         END
         $fn$`,
        `CREATE TRIGGER outbox_notify AFTER INSERT ON ${s}.outbox
         FOR EACH STATEMENT EXECUTE FUNCTION ${s}.notify_outbox()`,
      ];
    },
  },
];
