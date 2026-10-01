// Integration suites read these; `bun run infra:up` provides them locally, CI sets them.
process.env.RELAY_TEST_PG_URL ??= "postgres://relay:relay@localhost:55433/relay";
process.env.RELAY_TEST_REDIS_URL ??= "redis://localhost:56379";
process.env.RELAY_TEST_SQS_ENDPOINT ??= "http://localhost:54566";
