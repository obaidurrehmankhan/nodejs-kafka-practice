import { createConsumer, getTopic } from "./kafka";

function parseArgs(): { fromBeginning: boolean } {
  const args = process.argv.slice(2);
  const fromBeginning =
    args.includes("--from-beginning") || args.includes("--fromBeginning");
  return { fromBeginning };
}

async function main() {
  const { fromBeginning } = parseArgs();
  const groupId = "analytics-service";
  const topic = getTopic();
  const consumer = createConsumer(groupId);
  let shuttingDown = false;

  process.on("SIGINT", async () => {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log("\nCaught SIGINT, stopping consumer...");
    try {
      await consumer.stop();
      await consumer.disconnect();
    } finally {
      process.exit(0);
    }
  });

  try {
    await consumer.connect();
    console.log(
      `Consumer "${groupId}" connected to "${topic}" (fromBeginning=${fromBeginning}).`
    );

    await consumer.subscribe({ topic, fromBeginning });

    await consumer.run({
      autoCommit: true,
      eachMessage: async ({ partition, message }) => {
        const key = message.key?.toString() ?? "<null>";
        const value = message.value?.toString() ?? "<empty>";

        console.log(
          `[analytics-service] partition=${partition} offset=${message.offset} key=${key} ts=${message.timestamp} -> recording analytics for ${value}`
        );
      }
    });
  } catch (error) {
    console.error("Consumer error:", error);
    process.exitCode = 1;
    await consumer.disconnect();
  }
}

main().catch((error) => {
  console.error("Unexpected error:", error);
  process.exitCode = 1;
});
