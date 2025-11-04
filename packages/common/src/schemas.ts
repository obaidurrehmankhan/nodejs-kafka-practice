import { SchemaRegistry, SchemaType } from '@kafkajs/confluent-schema-registry';
import { env } from './env';

export const registry = new SchemaRegistry({ host: env.schemaRegistryUrl });

export const schemaSubjects = {
  orderCreatedValue: 'orders.events-value',
  paymentEventValue: 'payments.events-value',
  inventoryEventValue: 'inventory.events-value',
  orderStateValue: 'orders.state-value'
} as const;

export const registerSchema = async (subject: string, schema: Record<string, unknown>) => {
  return registry.register(
    {
      type: SchemaType.AVRO,
      schema: JSON.stringify(schema)
    },
    { subject }
  );
};
