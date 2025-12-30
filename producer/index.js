// producer/index.js
const { Kafka } = require("kafkajs");

const brokers = process.env.KAFKA_BROKERS ? process.env.KAFKA_BROKERS.split(",") : ["localhost:9092"];
const TOPIC = process.env.TOPIC || "orders";
const BATCH_SIZE = Number(process.env.BATCH_SIZE) || 5;       // flush when this many messages queued
const BATCH_TIMEOUT_MS = Number(process.env.BATCH_TIMEOUT_MS) || 2000; // flush every N ms at most

const kafka = new Kafka({ clientId: "order-producer", brokers });
const producer = kafka.producer();

let queue = [];
let flushTimer = null;
let sentCount = 0;

async function flush() {
  if (queue.length === 0) return;
  const toSend = queue;
  queue = [];
  if (flushTimer) {
    clearTimeout(flushTimer);
    flushTimer = null;
  }

  try {
    // Send as a single kafka "send" call (batch)
    await producer.send({
      topic: TOPIC,
      messages: toSend
    });
    sentCount += toSend.length;
    console.log(`🚀 Flushed ${toSend.length} messages (total sent: ${sentCount})`);
  } catch (err) {
    console.error("❌ Producer send failed:", err);
    // simple retry strategy: re-queue to try again later
    queue = toSend.concat(queue);
    scheduleFlush(1000);
  }
}

function scheduleFlush(ms = BATCH_TIMEOUT_MS) {
  if (flushTimer) return;
  flushTimer = setTimeout(flush, ms);
}

// create a message object with key and a header (schema version)
function makeMessage(order) {
  return {
    key: String(order.id), // ensures same id goes to same partition
    value: JSON.stringify(order),
    headers: { "schema-version": "1" } // tiny introduction to headers/schema evolution
  };
}

async function produceOne(order) {
  queue.push(makeMessage(order));
  if (queue.length >= BATCH_SIZE) {
    await flush();
  } else {
    //scheduleFlush();
  }
}

// --- Demo: produce orders at randomized intervals ---
async function run() {
  await producer.connect();
  console.log("Producer connected to:", brokers.join(","));

  // produce indefinitely for learning/demo
  setInterval(async () => {
    const order = {
      id: Math.floor(Math.random() * 100000),
      item: ["Laptop", "Phone", "Monitor", "Keyboard"][Math.floor(Math.random() * 4)],
      price: Math.floor(Math.random() * 90000) + 1000,
      time: new Date().toISOString()
    };
    await produceOne(order);
    console.log("📝 queued order:", order.id);
  }, 700 + Math.floor(Math.random() * 1300)); // random interval between ~0.7s - 2s

  // periodic metric print
  setInterval(() => {
    console.log(`📊 Queue size: ${queue.length} | Sent total: ${sentCount}`);
  }, 5000);
}

// graceful shutdown
process.on("SIGINT", async () => {
  console.log("SIGINT received: flushing queue and disconnecting producer...");
  try {
    await flush();
    await producer.disconnect();
  } catch (e) {
    console.error("Error during shutdown:", e);
  } finally {
    process.exit(0);
  }
});

run().catch((e) => {
  console.error("Producer run failed:", e);
  process.exit(1);
});
