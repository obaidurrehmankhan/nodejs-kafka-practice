import { processRows } from './processor';
import type { OutboxRecord } from './outbox';

describe('processRows', () => {
  const makeRow = (id: string): OutboxRecord => ({
    id,
    aggregateId: 'agg-' + id,
    type: 'OrderCreated',
    payload: {}
  });

  it('publishes and marks rows', async () => {
    const published: string[] = [];
    const marked: string[] = [];

    await processRows(
      [makeRow('1'), makeRow('2')],
      async (row) => {
        published.push(row.id);
      },
      async (id) => {
        marked.push(id);
      }
    );

    expect(published).toEqual(['1', '2']);
    expect(marked).toEqual(['1', '2']);
  });

  it('continues after publish failure', async () => {
    const marked: string[] = [];

    await processRows(
      [makeRow('1'), makeRow('2')],
      async (row) => {
        if (row.id === '1') {
          throw new Error('boom');
        }
      },
      async (id) => {
        marked.push(id);
      }
    );

    expect(marked).toEqual(['2']);
  });
});
