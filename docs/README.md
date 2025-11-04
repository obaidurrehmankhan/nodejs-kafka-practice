# node-kafka-real-strength

A production-inspired playground that demonstrates Apache Kafka's core strengths via a Node.js + TypeScript event-driven system. The stack wires together an order pipeline (orders → payments → inventory) and showcases topics, partitions, consumer groups, retries with dead-letter queues, schema evolution, log compaction, and observability.

See the architecture diagram in [architecture.mmd](architecture.mmd).

## Why this repo exists

Learning Kafka is easier when you can observe the moving parts. This repository provides:

- **Realistic topology**: multiple services communicating through Kafka with Postgres persistence.
- **Operational tooling**: Docker Compose spin-up for Kafka, Schema Registry, Kafka UI, Prometheus, and Grafana.
- **Patterns & best practices**: outbox pattern, idempotent consumers, retry/DLQ workflow, schema evolution, and compaction.
- **Observability**: Prometheus metrics, structured logs, and consumer lag dashboards.

## Quick start

```bash
pnpm install
pnpm docker:up
pnpm prisma generate
pnpm dev
```

Create an order:

```bash
curl -X POST http://localhost:3001/orders \
  -H 'content-type: application/json' \
  -d '{"customerId":"cust-1","items":[{"sku":"sku-123","qty":2}]}'
```

Follow the event flow through Kafka UI (http://localhost:8080), Grafana (http://localhost:3000, admin/admin), and the analytics service metrics at http://localhost:4000/metrics.

## Architecture

- **orders-api**: accepts HTTP requests, writes orders + outbox rows in a single transaction.
- **outbox-poller**: publishes pending outbox rows to Kafka using Avro schemas and schema registry.
- **payments-svc**: consumes `orders.events`, performs idempotent processing, emits `payments.events`, and routes failures to retry/DLQ topics.
- **inventory-svc**: reserves stock and mirrors the retry/DLQ behaviour of payments.
- **orchestrator**: watches `payments.events` + `inventory.events` and emits aggregated state to compacted `orders.state`.
- **analytics-svc**: exposes Prometheus metrics from raw event counts and state snapshots.

### Topics

| Topic | Type | Partitions | Key |
| --- | --- | --- | --- |
| orders.events | delete | 6 | orderId |
| orders.events.retry | delete | 6 | orderId |
| orders.events.dlq | delete | 6 | orderId |
| payments.events | delete | 3 | orderId |
| inventory.events | delete | 3 | orderId |
| orders.state | compacted | 3 | orderId |

### Retries & DLQ

1. Consumers process `orders.events`.
2. On failure they republish to `orders.events.retry` with `attempts` header incremented and `x-delay-ms` to instruct a backoff scheduler (implemented in-service).
3. When max attempts is exceeded, the message moves to `orders.events.dlq`.

### Schema evolution

- `OrderCreated` v1 contains `orderId`, `customerId`, and `items`.
- `OrderCreated` v2 adds optional `salesChannel` with a default, making it backward compatible.
- Use the scripts in `schemas/` to register schemas with Confluent Schema Registry.

### Observability

- Structured JSON logs include `correlationId` for traceability.
- Prometheus scrapes analytics service metrics (`events_processed_total`, `retry_attempts_total`, `dlq_total`, `processing_latency_seconds`).
- Grafana dashboard displays consumer lag when Prometheus scrapes Kafka lag metrics (hook up `kafka_exporter` or your provider of choice).

## Monitoring rebalances

1. Open Kafka UI.
2. Navigate to **Consumer Groups** and watch `orders-events-consumer` as you stop/start `payments-svc`.
3. Logs display `REBALANCING` and `STABLE` states from KafkaJS.

## Cleaning up

```bash
pnpm docker:down
pnpm docker:reset # remove volumes
```

## Next steps

- Integrate SASL/SCRAM authentication by filling placeholders in each service `.env`.
- Swap in Redis for message deduplication storage.
- Extend analytics to push metrics to Grafana Cloud or your preferred backend.
