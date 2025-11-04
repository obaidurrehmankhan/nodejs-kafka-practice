import pino from 'pino';
import { env } from './env';

export const logger = pino({
  name: env.serviceName,
  transport: process.env.NODE_ENV === 'production'
    ? undefined
    : {
        target: 'pino-pretty',
        options: {
          translateTime: 'SYS:standard',
          colorize: true
        }
      }
});

export const withCorrelation = (correlationId?: string) =>
  logger.child(correlationId ? { correlationId } : {});
