import {
  createConsumer,
  createProducer,
  env,
  eventsProcessed,
  logger,
  processingLatency,
  registry,
  schemaSubjects,
  topics,
  getPrisma
} from '@node-kafka/common';
import type { KafkaMessage, ConsumerRunConfig } from 'kafkajs';
import { v4 as uuid } from 'uuid';
import { deriveState } from './evaluator';

const prisma = getPrisma();
const producer = createProducer();

const paymentConsumer = createConsumer('orchestrator-payments');
const inventoryConsumer = createConsumer('orchestrator-inventory');

const decode = async (message: KafkaMessage) => {
  if (!message.value) {
    throw new Error('Missing value');
  }
  return registry.decode(message.value);
};

const emitOrderState = async (orderId: string, status: 'APPROVED' | 'REJECTED', correlationId: string) => {
  const payload = {
    orderId,
    status,
    correlationId,
    updatedAt: new Date().toISOString()
  };
  const schemaId = await registry.getLatestSchemaId(schemaSubjects.orderStateValue);
  const encoded = await registry.encode(schemaId, payload);
  await producer.send({
    topic: topics.ordersState,
    messages: [
      {
        key: orderId,
        value: encoded,
        headers: {
          messageId: uuid(),
          type: 'OrderStateChanged',
          version: '1',
          correlationId
        }
      }
    ]
  });
};

const evaluate = async (orderId: string, correlationId: string) => {
  const [payment, inventory] = await Promise.all([
    prisma.paymentState.findUnique({ where: { orderId } }),
    prisma.inventoryState.findUnique({ where: { orderId } })
  ]);

  const state = deriveState({
    payment: payment?.status as 'PAID' | 'REJECTED' | undefined,
    inventory: inventory?.status as 'RESERVED' | 'REJECTED' | undefined
  });

  if (state === 'PENDING') {
    return;
  }

  await emitOrderState(orderId, state, correlationId);
};

const handlePaymentMessage = async (message: KafkaMessage) => {
  const start = Date.now();
  const headers = message.headers ?? {};
  const correlationId = headers.correlationId?.toString() ?? uuid();
  try {
    const payload = (await decode(message)) as { orderId: string; status: 'PAID' | 'REJECTED' };
    await prisma.paymentState.upsert({
      where: { orderId: payload.orderId },
      create: { orderId: payload.orderId, status: payload.status },
      update: { status: payload.status }
    });
    await evaluate(payload.orderId, correlationId);
    eventsProcessed.inc({ service: env.serviceName, topic: topics.paymentsEvents, result: 'success' });
  } catch (err) {
    logger.error({ err }, 'payment orchestration failed');
    eventsProcessed.inc({ service: env.serviceName, topic: topics.paymentsEvents, result: 'failure' });
  } finally {
    processingLatency.observe({ service: env.serviceName, topic: topics.paymentsEvents }, (Date.now() - start) / 1000);
  }
};

const handleInventoryMessage = async (message: KafkaMessage) => {
  const start = Date.now();
  const headers = message.headers ?? {};
  const correlationId = headers.correlationId?.toString() ?? uuid();
  try {
    const payload = (await decode(message)) as { orderId: string; status: 'RESERVED' | 'REJECTED' };
    await prisma.inventoryState.upsert({
      where: { orderId: payload.orderId },
      create: { orderId: payload.orderId, status: payload.status },
      update: { status: payload.status }
    });
    await evaluate(payload.orderId, correlationId);
    eventsProcessed.inc({ service: env.serviceName, topic: topics.inventoryEvents, result: 'success' });
  } catch (err) {
    logger.error({ err }, 'inventory orchestration failed');
    eventsProcessed.inc({ service: env.serviceName, topic: topics.inventoryEvents, result: 'failure' });
  } finally {
    processingLatency.observe({ service: env.serviceName, topic: topics.inventoryEvents }, (Date.now() - start) / 1000);
  }
};

const run = async () => {
  await producer.connect();
  await paymentConsumer.connect();
  await inventoryConsumer.connect();
  await paymentConsumer.subscribe({ topic: topics.paymentsEvents, fromBeginning: true });
  await inventoryConsumer.subscribe({ topic: topics.inventoryEvents, fromBeginning: true });

  const paymentConfig: ConsumerRunConfig = {
    eachMessage: async ({ message }) => {
      await handlePaymentMessage(message);
    }
  };

  const inventoryConfig: ConsumerRunConfig = {
    eachMessage: async ({ message }) => {
      await handleInventoryMessage(message);
    }
  };

  await Promise.all([paymentConsumer.run(paymentConfig), inventoryConsumer.run(inventoryConfig)]);
};

void run();
