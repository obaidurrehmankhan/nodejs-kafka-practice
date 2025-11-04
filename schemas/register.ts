import { promises as fs } from 'fs';
import path from 'path';
import { registerSchema, schemaSubjects } from '@node-kafka/common';

const base = path.resolve(__dirname);

const files: Array<[string, string]> = [
  [schemaSubjects.orderCreatedValue, 'orders-events/order-created-value-v2.avsc'],
  [schemaSubjects.paymentEventValue, 'payments-events/payment-value.avsc'],
  [schemaSubjects.inventoryEventValue, 'inventory-events/inventory-value.avsc'],
  [schemaSubjects.orderStateValue, 'orders-state/order-state-value.avsc']
];

const run = async () => {
  for (const [subject, relPath] of files) {
    const fullPath = path.join(base, relPath);
    const schemaRaw = await fs.readFile(fullPath, 'utf8');
    const schema = JSON.parse(schemaRaw);
    const id = await registerSchema(subject, schema);
    console.log(`Registered ${subject} as id ${id.id}`);
  }
};

void run();
