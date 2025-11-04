import {
  createConsumer,
  createProducer,
  env,
  eventsProcessed,
  dlqEvents,
  logger,
  processingLatency,
  registry,
  retryAttempts,
  schemaSubjects,
  topics,
  getPrisma
} from '@node-kafka/common';
import type { KafkaMessage, ConsumerRunConfig } from 'kafkajs';
import { v4 as uuid } from 'uuid';

const prisma = getPrisma();
const consumer = createConsumer('inventory-service');
const producer = createProducer();

const MAX_ATTEMPTS = 3;

const ensureMessageProcessed = async (messageId: string) => {
  try {
    await prisma.processedMessage.create({
      data: {
        messageId,
        service: env.serviceName
      }
    });
    return true;
  } catch (err) {
    if ((err as { code?: string }).code === 'P2002') {
      return false;
    }
    throw err;
  }
};

const decodeOrder = async (message: KafkaMessage) => {
  if (!message.value) {
    throw new Error('Missing message value');
  }
  return registry.decode(message.value);
};

const handleFailure = async (message: KafkaMessage, attempts: number, correlationId: string) => {
  const headers = message.headers ?? {};
  const delayMs = Math.min(60000, 1000 * Math.pow(2, attempts));
  if (attempts > MAX_ATTEMPTS) {
    await producer.send({
      topic: topics.ordersEventsDlq,
      messages: [
        {
          key: message.key ?? undefined,
          value: message.value,
          headers: {
            ...headers,
            attempts: String(attempts),
            'x-delay-ms': String(delayMs)
          }
        }
      ]
    });
    dlqEvents.inc({ service: env.serviceName, topic: topics.ordersEvents });
    logger.error({ attempts, correlationId }, 'inventory routed to DLQ');
  } else {
    await producer.send({
      topic: topics.ordersEventsRetry,
      messages: [
        {
          key: message.key ?? undefined,
          value: message.value,
          headers: {
            ...headers,
            attempts: String(attempts),
            'x-delay-ms': String(delayMs)
          }
        }
      ]
    });
    retryAttempts.inc({ service: env.serviceName, topic: topics.ordersEvents });
    logger.warn({ attempts, correlationId }, 'inventory retry');
  }
};

const emitInventory = async (orderId: string, status: 'RESERVED' | 'REJECTED', correlationId: string) => {
  const payload = {
    orderId,
    status,
    correlationId,
    processedAt: new Date().toISOString()
  };
  const schemaId = await registry.getLatestSchemaId(schemaSubjects.inventoryEventValue);
  const encoded = await registry.encode(schemaId, payload);
  await producer.send({
    topic: topics.inventoryEvents,
    messages: [
      {
        key: orderId,
        value: encoded,
        headers: {
          messageId: uuid(),
          type: 'InventoryReserved',
          version: '1',
          correlationId
        }
      }
    ]
  });
};

const processMessage = async (message: KafkaMessage) => {
  const headers = message.headers ?? {};
  const messageId = headers.messageId?.toString() ?? uuid();
  const correlationId = headers.correlationId?.toString() ?? uuid();
  const attempts = Number(headers.attempts?.toString() ?? '0') + 1;

  const shouldProcess = await ensureMessageProcessed(messageId);
  if (!shouldProcess) {
    logger.info({ messageId }, 'duplicate message ignored (inventory)');
    return;
  }

  const start = Date.now();
  try {
    const payload = (await decodeOrder(message)) as { orderId: string; items: Array<{ sku: string; qty: number }> };
    const enoughStock = payload.items.every((item) => item.qty <= 5);
    if (!enoughStock) {
      throw new Error('Insufficient stock');
    }
    await emitInventory(payload.orderId, 'RESERVED', correlationId);
    eventsProcessed.inc({ service: env.serviceName, topic: topics.ordersEvents, result: 'success' });
  } catch (err) {
    eventsProcessed.inc({ service: env.serviceName, topic: topics.ordersEvents, result: 'failure' });
    await handleFailure(message, attempts, correlationId);
  } finally {
    processingLatency.observe({ service: env.serviceName, topic: topics.ordersEvents }, (Date.now() - start) / 1000);
  }
};

const runConsumer = async () => {
  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic: topics.ordersEvents, fromBeginning: true });

  const config: ConsumerRunConfig = {
    eachBatch: async ({ batch, heartbeat, commitOffsetsIfNecessary, resolveOffset, isRunning, isStale }) => {
      for (const message of batch.messages) {
        if (!isRunning() || isStale()) {
          break;
        }
        await processMessage(message);
        resolveOffset(message.offset);
        await commitOffsetsIfNecessary();
        await heartbeat();
      }
    }
  };

  await consumer.run(config);
};

void runConsumer();
