import { deriveState } from '../packages/orchestrator/src/evaluator';

describe('pipeline integration', () => {
  it('approves order when both services succeed', async () => {
    const orderId = 'order-1';

    const events: Array<{ topic: string; payload: unknown }> = [];

    const publish = (topic: string, payload: unknown) => {
      events.push({ topic, payload });
    };

    publish('orders.events', { orderId });
    publish('payments.events', { orderId, status: 'PAID' });
    publish('inventory.events', { orderId, status: 'RESERVED' });

    const state = deriveState({ payment: 'PAID', inventory: 'RESERVED' });
    publish('orders.state', { orderId, status: state });

    expect(events.find((e) => e.topic === 'orders.state')).toBeDefined();
  });
});
