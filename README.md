# Kafka Signup Demo

Simple end-to-end playground for a user signup flow backed by Kafka. Run everything with Docker + Node, then experiment with producers, consumer groups, offsets, replays, and Kafka-UI.

## Problem We’re Targeting

Traditional request-response signup flows tightly couple your API to downstream tasks (email, analytics, etc.). If one downstream is slow or down, the whole flow suffers. This demo shows how **Kafka decouples** producers from consumers, enabling **fan-out**, **independent scaling**, **per-key ordering**, **rebalancing**, and **replay** without changing the producer.

## Prereqs

* Docker Desktop or Docker Engine + Docker Compose plugin
* Node.js 18 or newer (with npm)

## 1. Start Kafka & Kafka-UI

```bash
docker compose up -d
```

> Using the `bitnamilegacy/kafka` image keeps the Bitnami KRaft setup accessible without requiring a VMware registry login.

Check status (optional):

```bash
docker compose ps
```

Kafka-UI is available at [http://localhost:8080](http://localhost:8080) once the containers are healthy.

## 2. Install the Node demo

```bash
cd app
cp .env.example .env
npm install
```

## 3. Create the topic

```bash
npm run create:topic
```

Creates `user.signup` with 3 partitions (re-run safely).

## 4. Produce signup events

```bash
npm run produce
```

* Defaults: 20 events, keys cycling over users `u1,u2,u3`
* Override event count and keys:

  ```bash
  npm run produce -- --n 12 --users u1,u2
  ```

Each send logs the partition + offset so you can see key-based ordering in action.

## 5. Consume with the email-service group

```bash
npm run email
```

* Start multiple terminals with the same command to watch Kafka rebalance partitions across instances.
* Replay from the beginning by starting with:

  ```bash
  npm run email -- --from-beginning
  ```

## 6. Consume with the analytics-service group (fan-out)

```bash
npm run analytics
```

This group sees every message independently of the email service. Use `--from-beginning` to replay here as well.

## 7. Explore via Kafka-UI

Open [http://localhost:8080](http://localhost:8080) to inspect topics, partitions, offsets, consumer lag, and messages.

## 8. Tear down

Stop consumers/producers with `Ctrl+C`, then:

```bash
docker compose down
```

---

## End Result to Notice

* **Per-key ordering:** For the same user key (e.g., `u1`), consumer logs show offsets increasing **monotonically on a single partition**.
* **Fan-out:** Both consumer groups (`email-service`, `analytics-service`) receive **all events independently**.
* **Rebalancing:** Starting a second `email-service` instance triggers **partition redistribution** across instances in that group.
* **Replay & catch-up:** Starting a consumer with `--from-beginning` replays history; without it, it **resumes from last committed offset**. Lag in Kafka-UI rises during backlog and **drops to zero** as consumers catch up.
* **Partition/offset visibility:** Kafka-UI shows **3 partitions** for `user.signup` and offsets advancing as you produce events.
