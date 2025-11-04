# Troubleshooting

## Kafka broker fails to start
- Ensure Docker has at least 4GB of memory.
- Remove old volumes via `pnpm docker:reset` to clear incompatible log dirs.
- Check broker logs: `docker compose -f docker/compose.yml logs kafka`.

## Schema registry connection refused
- Verify `SCHEMA_REGISTRY_URL` in each `.env` points to `http://schema-registry:8081` when running inside Docker.
- Ensure the schema registry container is healthy: `docker compose -f docker/compose.yml ps`.

## Prisma migration errors
- Run `pnpm prisma migrate deploy` before starting services in production.
- Confirm `POSTGRES_URL` environment variable matches `postgresql://kafka:kafka@postgres:5432/kafka` in Docker.

## Kafka consumer rebalancing loops
- Inspect service logs for repeated `REBALANCE_IN_PROGRESS`. This typically happens if the consumer crashes while processing.
- Verify manual commits occur after successful processing; see consumer implementations for details.
- Reduce `max.poll.interval.ms` in service config if processing is long-lived.

## Messages stuck in retry topic
- Use Kafka UI to inspect headers `attempts` and `x-delay-ms`.
- Ensure the retry consumer schedules delayed reprocessing; see `packages/payments-svc/src/retry.ts` and `packages/inventory-svc/src/retry.ts` for logic.
- After max attempts the message should be rerouted to `orders.events.dlq`.

## Metrics missing in Grafana
- Confirm Prometheus container is running and scraping `analytics-svc`.
- Visit http://localhost:9090 and run `events_processed_total` query.
- If you add Kafka lag exporters, update `docs/prometheus.yml` to scrape them as well.
