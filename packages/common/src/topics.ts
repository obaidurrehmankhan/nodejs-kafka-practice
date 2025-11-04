export const topics = {
  ordersEvents: 'orders.events',
  ordersEventsRetry: 'orders.events.retry',
  ordersEventsDlq: 'orders.events.dlq',
  paymentsEvents: 'payments.events',
  inventoryEvents: 'inventory.events',
  ordersState: 'orders.state'
} as const;

export type TopicName = (typeof topics)[keyof typeof topics];
