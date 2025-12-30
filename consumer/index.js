// consumer/index.js
const { Kafka } = require("kafkajs");

const brokers = process.env.KAFKA_BROKERS ? process.env.KAFKA_BROKERS.split(",") : ["localhost:9092"];
const TOPIC = process.env.TOPIC || "orders";
const DLQ_TOPIC = process.env.DLQ_TOPIC || "orders-dlq";
const GROUP_ID = process.env.GROUP_ID || "notification-group";
const MAX_RETRIES = Number(process.env.MAX_RETRIES) || 3;

const kafka = new Kafka({ clientId: "notification-consumer", brokers });
const consumer = kafka.consumer({ groupId: GROUP_ID });
// consumer will use a producer for DLQ
const dlqProducer = kafka.producer();

let processed = 0;
let failed = 0;

// helper: exponential backoff
const wait = (ms) => new Promise((r) => setTimeout(r, ms));

async function handleMessageWithRetries(parsed, meta) {
  let attempt = 0;
  while (attempt <= MAX_RETRIES) {
    try {
      // simulate processing load (random small delay)
      await wait(100 + Math.floor(Math.random() * 200));
      // demo logic: pretend processing fails for certain ids (for testing)
      if (parsed.id % 17 === 0 && attempt < 2) {
        throw new Error("simulated processing error (transient)");
      }
      // If success:
      processed++;
      console.log(`✅ Processed id=${parsed.id}, parsed item = ${parsed.item} (attempt ${attempt + 1})`);
      return true;
    } catch (err) {
      attempt++;
      console.warn(`⚠️ Processing failed for id=${parsed.id}, attempt ${attempt}:`, err.message);
      if (attempt > MAX_RETRIES) {
        failed++;
        console.error(`⛔ Moving id=${parsed.id} to DLQ after ${attempt} attempts`);
        // push to DLQ with original headers + failure info
        await dlqProducer.send({
          topic: DLQ_TOPIC,
          messages: [{
            key: String(parsed.id),
            value: JSON.stringify({ original: parsed, error: err.message, failedAt: new Date().toISOString() }),
            headers: { "x-original-topic": TOPIC }
          }]
        });
        return false;
      }
      // exponential backoff before retrying
      await wait(200 * Math.pow(2, attempt - 1));
    }
  }
}

async function run() {
  await dlqProducer.connect();
  await consumer.connect();
  console.log("Consumer connected to:", brokers.join(","));

  // ensure topic subscription
  await consumer.subscribe({ topic: TOPIC, fromBeginning: true });

  // using eachBatch to process batches; gives you control (commits, ordering)
  await consumer.run({
    autoCommit: true, // keep simple for now; you can switch to manual commits later
    eachBatch: async ({ batch, resolveOffset, heartbeat, isRunning, isStale }) => {
      console.log(`\n📥 Received batch: topic=${batch.topic} partition=${batch.partition} messages=${batch.messages.length}`);
      for (const message of batch.messages) {
        if (!isRunning() || isStale()) break;

        try {
          const parsed = JSON.parse(message.value.toString());
          await handleMessageWithRetries(parsed, { topic: batch.topic, partition: batch.partition, offset: message.offset });
          // mark the offset as processed for autoCommit/manual commit scenarios
          resolveOffset(message.offset);
          await heartbeat(); // keep session alive if processing long
        } catch (err) {
          console.error("Unexpected error handling message:", err);
          // optionally send to DLQ here
        }
      }
      // After processing the batch (autoCommit true will commit offsets periodically)
    }
  });

  // periodic stats
  setInterval(() => {
    console.log(`📈 Stats — processed: ${processed} | moved-to-dlq: ${failed}`);
  }, 7000);
}

// graceful shutdown
process.on("SIGINT", async () => {
  console.log("SIGINT received: disconnecting consumer and DLQ-producer...");
  try {
    await consumer.disconnect();
    await dlqProducer.disconnect();
  } catch (e) {
    console.error("Error during shutdown:", e);
  } finally {
    process.exit(0);
  }
});

run().catch((e) => {
  console.error("Consumer run failed:", e);
  process.exit(1);
});
