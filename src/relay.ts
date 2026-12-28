import { Kafka } from "kafkajs";
import { pool } from "./db";

const kafka = new Kafka({
  clientId: "outbox-relay",
  brokers: [process.env.KAFKA_BROKER ?? "localhost:9092"],
});

const producer = kafka.producer();
const POLL_INTERVAL_MS = 2000;

async function processBatch() {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");

    // SKIP LOCKED allows multiple relay instances to run safely in parallel
    const { rows } = await client.query(
      `SELECT id, event_id, event_type, payload
       FROM outbox
       WHERE status = 'pending'
       ORDER BY created_at ASC
       LIMIT 10
       FOR UPDATE SKIP LOCKED`
    );

    for (const row of rows) {
      await producer.send({
        topic: "orders.events",
        messages: [
          {
            key: row.event_id,
            value: JSON.stringify({
              eventId: row.event_id,
              eventType: row.event_type,
              data: row.payload,
            }),
          },
        ],
      });

      await client.query(
        `UPDATE outbox SET status = 'sent', sent_at = NOW() WHERE id = $1`,
        [row.id]
      );
      console.log(`Relayed ${row.event_id} -> Kafka`);
    }

    await client.query("COMMIT");
  } catch (err) {
    await client.query("ROLLBACK");
    console.error("Relay batch failed (will retry):", err);
  } finally {
    client.release();
  }
}

async function start() {
  await producer.connect();
  console.log("Message Relay started (polling every 2s)...");
  setInterval(processBatch, POLL_INTERVAL_MS);
}

start().catch((err) => {
  console.error(err);
  process.exit(1);
});
