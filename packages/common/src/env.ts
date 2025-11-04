import dotenv from 'dotenv';

dotenv.config();

export const env = {
  kafkaBrokers: (process.env.KAFKA_BROKERS ?? '').split(',').map((b) => b.trim()).filter(Boolean),
  schemaRegistryUrl: process.env.SCHEMA_REGISTRY_URL ?? 'http://localhost:8081',
  postgresUrl: process.env.POSTGRES_URL ?? 'postgresql://kafka:kafka@localhost:5432/kafka',
  serviceName: process.env.SERVICE_NAME ?? 'unknown-service',
  saslUsername: process.env.KAFKA_SASL_USERNAME,
  saslPassword: process.env.KAFKA_SASL_PASSWORD,
  saslMechanism: process.env.KAFKA_SASL_MECHANISM,
  metricsPort: Number(process.env.METRICS_PORT ?? '4000')
};

export const requireEnv = (name: string): string => {
  const value = process.env[name];
  if (!value) {
    throw new Error(`Environment variable ${name} is required`);
  }
  return value;
};
