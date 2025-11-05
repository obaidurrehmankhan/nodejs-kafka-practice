import { Kafka, KafkaConfig, logLevel } from "kafkajs";
import dotenv from "dotenv";

dotenv.config();

const brokers = process.env.KAFKA_BROKERS?.split(",")
  .map((broker) => broker.trim())
  .filter(Boolean);

if (!brokers || brokers.length === 0) {
  throw new Error("KAFKA_BROKERS env var is required (comma-separated list).");
}

const topic = process.env.TOPIC ?? "user.signup";

const baseConfig: KafkaConfig = {
  clientId: "signup-demo",
  brokers,
  logLevel: logLevel.INFO
};

const kafka = new Kafka(baseConfig);

export const getTopic = () => topic;
export const createAdmin = () => kafka.admin();
export const createProducer = () =>
  kafka.producer({
    allowAutoTopicCreation: false,
    idempotent: true,
    maxInFlightRequests: 1
  });
export const createConsumer = (groupId: string) =>
  kafka.consumer({
    groupId,
    allowAutoTopicCreation: false
  });
