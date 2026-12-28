import { Kafka } from "kafkajs";
import { pool } from "./db";

const kafka = new Kafka({
  clientId: "order-consumer",
  brokers: [process.env.KAFKA_BROKER ?? "localhost:9092"],
});

const consumer = kafka.consumer({ groupId: "fulfillment-service" });

async function start() {
  await consumer.connect();
  await consumer.subscribe({ topic: "orders.events", fromBeginning: true });
  console.log("Idempotent Consumer listening on orders.events...");

  await consumer.run({
    eachMessage: async ({ message }) => {
      if (!message.value) return;
      const event = JSON.parse(message.value.toString());
      const client = await pool.connect();

      try {
        await client.query("BEGIN");

        // Idempotency guard: if event_id already exists, skip duplicate
        const res = await client.query(
          `INSERT INTO processed_events (event_id)
           VALUES ($1)
           ON CONFLICT (event_id) DO NOTHING
           RETURNING event_id`,
          [event.eventId]
        );

        if (res.rowCount === 0) {
          console.log(`Duplicate skipped: ${event.eventId}`);
          await client.query("ROLLBACK");
          return;
        }

        // Perform downstream side-effect here (e.g., ship order / send email)
        console.log(`Processed ${event.eventId}:`, event.data);

        await client.query("COMMIT");
      } catch (err) {
        await client.query("ROLLBACK");
        throw err;
      } finally {
        client.release();
      }
    },
  });
}

start().catch((err) => {
  console.error(err);
  process.exit(1);
});
