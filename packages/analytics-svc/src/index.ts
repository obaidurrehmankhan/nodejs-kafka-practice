import express from 'express';
import {
  createConsumer,
  env,
  eventsProcessed,
  logger,
  metricsRegistry,
  processingLatency,
  registry as schemaRegistry,
  topics
} from '@node-kafka/common';
import type { KafkaMessage, ConsumerRunConfig } from 'kafkajs';

interface CountBucket {
  count: number;
  topic: string;
  minute: string;
}

const app = express();
const port = env.metricsPort;

const counts = new Map<string, CountBucket>();

const increment = (topic: string) => {
  const minute = new Date().toISOString().slice(0, 16);
  const key = `${topic}-${minute}`;
  const bucket = counts.get(key) ?? { topic, minute, count: 0 };
  bucket.count += 1;
  counts.set(key, bucket);
};

const decode = async (message: KafkaMessage) => {
  if (!message.value) {
    return null;
  }
  return schemaRegistry.decode(message.value);
};

const runConsumer = async (topic: string) => {
  const consumer = createConsumer(`analytics-${topic}`);
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });

  const config: ConsumerRunConfig = {
    eachMessage: async ({ message }) => {
      const start = Date.now();
      try {
        await decode(message);
        increment(topic);
        eventsProcessed.inc({ service: env.serviceName, topic, result: 'success' });
      } catch (err) {
        logger.error({ err }, 'analytics decode failure');
        eventsProcessed.inc({ service: env.serviceName, topic, result: 'failure' });
      } finally {
        processingLatency.observe({ service: env.serviceName, topic }, (Date.now() - start) / 1000);
      }
    }
  };

  await consumer.run(config);
};

app.get('/metrics', async (_req, res) => {
  const snapshot = Array.from(counts.values());
  res.setHeader('Content-Type', 'text/plain');
  const histogram = snapshot
    .map((bucket) => `topic_counts_total{topic="${bucket.topic}",minute="${bucket.minute}"} ${bucket.count}`)
    .join('\n');
  res.send(`# topic_counts\n${histogram}\n\n${await metricsRegistry.metrics()}`);
});

app.listen(port, () => {
  logger.info({ port }, 'analytics metrics listening');
});

void runConsumer(topics.ordersEvents);
void runConsumer(topics.ordersState);
