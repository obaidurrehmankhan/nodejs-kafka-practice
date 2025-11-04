import { env, logger } from '@node-kafka/common';
import { createApp } from './app';

const port = process.env.PORT ?? '3000';

const start = async () => {
  const app = createApp();
  app.listen(Number(port), () => {
    logger.info({ port, service: env.serviceName }, 'orders-api listening');
  });
};

void start();
