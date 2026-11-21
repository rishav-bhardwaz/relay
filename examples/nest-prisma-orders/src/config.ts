export const config = {
  databaseUrl: process.env.DATABASE_URL ?? "postgres://relay:relay@localhost:55433/relay",
  sqsEndpoint: process.env.SQS_ENDPOINT ?? "http://localhost:54566",
  queueName: process.env.QUEUE_NAME ?? "orders-events.fifo",
  relaySchema: process.env.RELAY_SCHEMA ?? "relay",
};
