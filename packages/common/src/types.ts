export interface KafkaMessageHeaders {
  messageId: string;
  type: string;
  version: string;
  correlationId: string;
  attempts?: string;
  ['x-delay-ms']?: string;
}

export interface OrderCreatedPayload {
  orderId: string;
  customerId: string;
  items: Array<{ sku: string; qty: number }>;
  salesChannel?: string;
  createdAt: string;
}
