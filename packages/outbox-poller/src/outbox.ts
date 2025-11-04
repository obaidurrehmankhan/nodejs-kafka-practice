import { getPrisma, createProducer, topics, registry, logger, schemaSubjects } from '@node-kafka/common';
import { v4 as uuid } from 'uuid';

const prisma = getPrisma();

export interface OutboxRecord {
  id: string;
  aggregateId: string;
  type: string;
  payload: Record<string, unknown>;
}

export const fetchPendingRows = async (limit = 100): Promise<OutboxRecord[]> => {
  const rows = await prisma.$queryRaw<OutboxRecord[]>`
    SELECT id, "aggregateId", type, payload
    FROM "OrdersOutbox"
    WHERE "sentAt" IS NULL
    ORDER BY "createdAt"
    FOR UPDATE SKIP LOCKED
    LIMIT ${limit}
  `;
  return rows;
};

export const markSent = async (id: string) => {
  await prisma.ordersOutbox.update({
    where: { id },
    data: { sentAt: new Date() }
  });
};

const getOrderSchemaId = () => registry.getLatestSchemaId(schemaSubjects.orderCreatedValue);

export const publishRow = async (row: OutboxRecord) => {
  const producer = createProducer();
  await producer.connect();
  const messageId = uuid();
  const correlationId = (row.payload.correlationId as string | undefined) ?? uuid();
  const schemaId = await getOrderSchemaId();
  const encoded = await registry.encode(schemaId, row.payload);
  await producer.send({
    topic: topics.ordersEvents,
    messages: [
      {
        key: row.aggregateId,
        value: encoded,
        headers: {
          messageId,
          type: row.type,
          version: '2',
          correlationId
        }
      }
    ]
  });
  await producer.disconnect();
  logger.info({ rowId: row.id, messageId }, 'outbox row published');
};
