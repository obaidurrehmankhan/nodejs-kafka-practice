import { Kafka, logLevel, type SASLOptions } from 'kafkajs';
import { env } from './env';
import { logger } from './logger';

const createSaslConfig = (): SASLOptions | undefined => {
  if (env.saslMechanism && env.saslUsername && env.saslPassword) {
    return {
      mechanism: env.saslMechanism as SASLOptions['mechanism'],
      username: env.saslUsername,
      password: env.saslPassword
    };
  }
  return undefined;
};

export const kafka = new Kafka({
  clientId: env.serviceName,
  brokers: env.kafkaBrokers.length ? env.kafkaBrokers : ['localhost:9092'],
  ssl: process.env.KAFKA_SSL === 'true',
  sasl: createSaslConfig(),
  logLevel: logLevel.INFO,
  logCreator: () => ({ namespace, level, label, log }) => {
    logger.info({ namespace, level, ...log }, label);
  }
});

export const createProducer = () => kafka.producer({ allowAutoTopicCreation: false });

export const createConsumer = (groupId: string) =>
  kafka.consumer({
    groupId,
    retry: {
      retries: 8
    }
  });
