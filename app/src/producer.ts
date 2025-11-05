import { createProducer, getTopic } from "./kafka";

interface Options {
  total: number;
  users: string[];
}

function parseArgs(): Options {
  const args = process.argv.slice(2);
  let total = 20;
  let users = ["u1", "u2", "u3"];

  for (let i = 0; i < args.length; i += 1) {
    const arg = args[i];

    if (arg === "--n") {
      const next = args[i + 1];
      if (!next) {
        throw new Error("Expected a number after --n");
      }
      total = Number(next);
      i += 1;
      continue;
    }

    if (arg.startsWith("--n=")) {
      total = Number(arg.split("=", 2)[1]);
      continue;
    }

    if (arg === "--users") {
      const next = args[i + 1];
      if (!next) {
        throw new Error("Expected a comma list after --users");
      }
      users = next.split(",").map((user) => user.trim()).filter(Boolean);
      i += 1;
      continue;
    }

    if (arg.startsWith("--users=")) {
      const next = arg.split("=", 2)[1];
      users = next.split(",").map((user) => user.trim()).filter(Boolean);
    }
  }

  if (!Number.isFinite(total) || total <= 0) {
    throw new Error("--n must be a positive integer");
  }

  if (users.length === 0) {
    throw new Error("At least one user id is required");
  }

  return { total, users };
}

async function main() {
  const { total, users } = parseArgs();
  const topic = getTopic();
  const producer = createProducer();
  let shuttingDown = false;

  process.on("SIGINT", async () => {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log("\nCaught SIGINT, disconnecting producer...");
    await producer.disconnect();
    process.exit(0);
  });

  try {
    await producer.connect();
    console.log(
      `Producing ${total} signup events onto "${topic}" with users: ${users.join(
        ", "
      )}`
    );

    for (let i = 0; i < total; i += 1) {
      const userId = users[i % users.length];
      const payload = {
        userId,
        eventNumber: i + 1,
        email: `${userId}@example.test`,
        occurredAt: new Date().toISOString()
      };

      const responses = await producer.send({
        acks: -1,
        topic,
        messages: [
          {
            key: userId,
            value: JSON.stringify(payload)
          }
        ]
      });

      for (const { partition, baseOffset } of responses) {
        console.log(
          `Produced user=${userId} event=${payload.eventNumber} partition=${partition} offset=${baseOffset}`
        );
      }
    }

    console.log("All events produced.");
  } catch (error) {
    console.error("Failed to produce events:", error);
    process.exitCode = 1;
  } finally {
    await producer.disconnect();
  }
}

main().catch((error) => {
  console.error("Unexpected error:", error);
  process.exitCode = 1;
});
