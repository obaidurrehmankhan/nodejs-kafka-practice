import { PrismaClient } from '@prisma/client';
import { env } from './env';

let client: PrismaClient | undefined;

export const getPrisma = () => {
  if (!client) {
    client = new PrismaClient({
      datasources: {
        db: {
          url: env.postgresUrl
        }
      }
    });
  }
  return client;
};
