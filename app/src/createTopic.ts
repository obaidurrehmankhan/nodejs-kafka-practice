import { createAdmin, getTopic } from "./kafka";

async function main() {
  const admin = createAdmin();
  const topic = getTopic();

  try {
    await admin.connect();

    const existing = await admin.listTopics();
    if (existing.includes(topic)) {
      console.log(`Topic "${topic}" already exists.`);
      return;
    }

    const created = await admin.createTopics({
      waitForLeaders: true,
      topics: [
        {
          topic,
          numPartitions: 3,
          replicationFactor: 1,
          configEntries: [
            // Keep retention infinite for easy replays during the demo.
            { name: "retention.ms", value: "-1" }
          ]
        }
      ]
    });

    if (created) {
      console.log(`Topic "${topic}" created with 3 partitions.`);
    } else {
      console.log(`Topic "${topic}" already existed (race condition).`);
    }
  } catch (error) {
    console.error("Failed to create topic:", error);
    process.exitCode = 1;
  } finally {
    await admin.disconnect();
  }
}

main().catch((error) => {
  console.error("Unexpected error:", error);
  process.exitCode = 1;
});
