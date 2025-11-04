import { logger } from '@node-kafka/common';
import { fetchPendingRows, markSent, publishRow } from './outbox';
import { processRows } from './processor';

const POLL_INTERVAL_MS = 500;

const poll = async () => {
  try {
    const rows = await fetchPendingRows();
    await processRows(rows, publishRow, markSent);
  } catch (err) {
    logger.error({ err }, 'outbox query failed');
  }
};

const start = () => {
  logger.info('starting outbox poller');
  setInterval(() => {
    void poll();
  }, POLL_INTERVAL_MS);
};

start();
