import { Counter, Histogram, Registry } from 'prom-client';

export const metricsRegistry = new Registry();

export const eventsProcessed = new Counter({
  name: 'events_processed_total',
  help: 'Total processed events by topic/type',
  labelNames: ['service', 'topic', 'result']
});

export const retryAttempts = new Counter({
  name: 'retry_attempts_total',
  help: 'Total retry attempts',
  labelNames: ['service', 'topic']
});

export const dlqEvents = new Counter({
  name: 'dlq_total',
  help: 'Total events routed to DLQ',
  labelNames: ['service', 'topic']
});

export const processingLatency = new Histogram({
  name: 'processing_latency_seconds',
  help: 'Processing latency per message',
  labelNames: ['service', 'topic'],
  buckets: [0.01, 0.05, 0.1, 0.5, 1, 5]
});

metricsRegistry.registerMetric(eventsProcessed);
metricsRegistry.registerMetric(retryAttempts);
metricsRegistry.registerMetric(dlqEvents);
metricsRegistry.registerMetric(processingLatency);
