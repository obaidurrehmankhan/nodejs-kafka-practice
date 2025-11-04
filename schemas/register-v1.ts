import { promises as fs } from 'fs';
import path from 'path';
import { registerSchema, schemaSubjects } from '@node-kafka/common';

const base = path.resolve(__dirname);

const run = async () => {
  const fullPath = path.join(base, 'orders-events/order-created-value-v1.avsc');
  const schemaRaw = await fs.readFile(fullPath, 'utf8');
  const schema = JSON.parse(schemaRaw);
  const id = await registerSchema(schemaSubjects.orderCreatedValue, schema);
  console.log(`Registered v1 orders schema as id ${id.id}`);
};

void run();
