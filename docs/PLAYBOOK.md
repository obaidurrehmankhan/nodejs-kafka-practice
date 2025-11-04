# Operations Playbook

## Replaying messages from a specific offset
1. Pause consumers that process the target topic.
2. Open Kafka UI → Topics → `orders.events` → Partitions.
3. Use the **Set Offset** action to rewind to the desired offset.
4. Resume the consumers; they will reprocess from the chosen position.

## Replaying from CLI
```bash
# example: reset consumer group to beginning
kafka-consumer-groups --bootstrap-server localhost:9092 \
  --group payments-service \
  --topic orders.events \
  --reset-offsets --to-earliest --execute
```

## Inspecting DLQ entries
1. In Kafka UI, open `orders.events.dlq`.
2. Inspect headers to see `messageId`, `attempts`, and `correlationId`.
3. Replay manually by copying the payload and producing back to `orders.events` (remember to update headers).

## Schema evolution workflow
1. Update Avro schema in `schemas/orders-events/order-created-value-v2.avsc`.
2. Run `pnpm schemas:register` to register new version (script uses compatibility type `BACKWARD`).
3. Restart producers to pick up the new schema ID.
4. Validate consumers automatically using the schema registry client.

## Observability checklist
- `analytics-svc` `/metrics` exposes cumulative counters.
- Grafana dashboard "Kafka Consumer Lag" displays consumer latency.
- Structured logs include `service`, `correlationId`, and `messageId` for audit trails.
