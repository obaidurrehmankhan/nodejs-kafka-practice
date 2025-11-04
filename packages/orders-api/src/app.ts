import express from 'express';
import bodyParser from 'body-parser';
import { StatusCodes } from 'http-status-codes';
import { getPrisma, logger } from '@node-kafka/common';
import type { PrismaClient } from '@prisma/client';
import { v4 as uuid } from 'uuid';

export const createApp = (deps?: { prisma?: PrismaClient }) => {
  const prisma = deps?.prisma ?? getPrisma();
  const app = express();
  app.use(bodyParser.json());

  app.post('/orders', async (req, res) => {
    const { items, customerId } = req.body ?? {};

    if (!Array.isArray(items) || typeof customerId !== 'string') {
      return res.status(StatusCodes.BAD_REQUEST).json({ message: 'Invalid payload' });
    }

    const orderId = uuid();
    const correlationId = uuid();

    await prisma.$transaction(async (tx) => {
      await tx.order.create({
        data: {
          id: orderId,
          customerId,
          items
        }
      });

      await tx.ordersOutbox.create({
        data: {
          aggregateId: orderId,
          type: 'OrderCreated',
          payload: {
            orderId,
            customerId,
            items,
            createdAt: new Date().toISOString(),
            correlationId
          }
        }
      });
    });

    logger.info({ orderId, correlationId }, 'Order persisted with outbox row');

    return res.status(StatusCodes.CREATED).json({ orderId, correlationId });
  });

  app.get('/health', (_, res) => {
    res.json({ status: 'ok' });
  });

  return app;
};
