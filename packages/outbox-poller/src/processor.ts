import { logger } from '@node-kafka/common';
import type { OutboxRecord } from './outbox';

type PublishFn = (row: OutboxRecord) => Promise<void>;
type MarkSentFn = (id: string) => Promise<void>;

export const processRows = async (
  rows: OutboxRecord[],
  publish: PublishFn,
  markSent: MarkSentFn
) => {
  for (const row of rows) {
    try {
      await publish(row);
      await markSent(row.id);
    } catch (err) {
      logger.error({ err, rowId: row.id }, 'failed to process outbox row');
    }
  }
};
