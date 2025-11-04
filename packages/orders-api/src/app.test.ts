import request from 'supertest';
import type { PrismaClient } from '@prisma/client';
import { createApp } from './app';

describe('orders-api', () => {
  const createMockPrisma = () => {
    const orders: any[] = [];
    const outbox: any[] = [];
    const prisma = {
      $transaction: async (cb: (tx: any) => Promise<void>) => {
        await cb({ order: prisma.order, ordersOutbox: prisma.ordersOutbox });
      },
      order: {
        create: async ({ data }: { data: any }) => {
          orders.push(data);
          return data;
        }
      },
      ordersOutbox: {
        create: async ({ data }: { data: any }) => {
          outbox.push(data);
          return data;
        }
      }
    } as unknown as PrismaClient;

    return { prisma, orders, outbox };
  };

  it('creates order and outbox entry', async () => {
    const { prisma, orders, outbox } = createMockPrisma();

    const response = await request(createApp({ prisma }))
      .post('/orders')
      .send({ customerId: 'cust-1', items: [{ sku: 'sku', qty: 1 }] })
      .expect(201);

    expect(response.body.orderId).toBeDefined();
    expect(orders).toHaveLength(1);
    expect(outbox).toHaveLength(1);
  });
});
