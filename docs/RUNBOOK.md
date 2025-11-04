# Runbook

## Starting the stack locally
1. `pnpm docker:up`
2. `pnpm prisma migrate deploy`
3. `pnpm prisma generate`
4. `pnpm dev`

## Creating required Kafka topics
The included services rely on pre-created topics. Run this script once the broker is running:

```bash
docker compose -f docker/compose.yml exec kafka \
  kafka-topics --bootstrap-server kafka:29092 \
  --create --if-not-exists --topic orders.events --partitions 6 --replication-factor 1 --config cleanup.policy=delete
# repeat for other topics or use scripts/topic-bootstrap.sh (coming soon)
```

## Registering Avro schemas
```bash
pnpm schemas:register:v1 # seed baseline schema
pnpm schemas:register    # evolve to v2 + register downstream schemas
```

## Deploying to production
- Swap Docker Compose for your orchestrator of choice (Kubernetes, Nomad, ECS).
- Configure secrets for `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`, and `KAFKA_SASL_MECHANISM`.
- Use managed Postgres and ensure Prisma migrations run via CI/CD prior to deployment.
- Provision Prometheus/Grafana and update scrape targets to match the analytics service deployment.

## Incident response checklist
- Inspect Kafka UI for consumer lag or DLQ growth.
- Check Prometheus metrics for spikes in `retry_attempts_total`.
- Replay DLQ messages through the CLI as documented in [PLAYBOOK.md](PLAYBOOK.md).
- Use Prisma Studio or psql to verify `processed_messages` table for idempotency issues.
