import { pool } from "./db";

async function createOrder(userId: string, amount: number) {
  const client = await pool.connect();
  const eventId = `evt_${Math.floor(Math.random() * 10000)}`;

  try {
    // ONE ACID transaction: either BOTH commit, or BOTH roll back.
    await client.query("BEGIN");

    const orderRes = await client.query(
      `INSERT INTO orders (user_id, amount, status)
       VALUES ($1, $2, 'PAID')
       RETURNING id, user_id, amount, status`,
      [userId, amount]
    );
    const order = orderRes.rows[0];

    await client.query(
      `INSERT INTO outbox (event_id, event_type, payload)
       VALUES ($1, $2, $3)`,
      [
        eventId,
        "OrderCreated",
        JSON.stringify({
          eventId,
          orderId: order.id,
          userId: order.user_id,
          amount: order.amount,
        }),
      ]
    );

    await client.query("COMMIT");
    console.log(`Committed order ${order.id} + outbox event ${eventId}`);
  } catch (err) {
    await client.query("ROLLBACK");
    console.error("Transaction rolled back:", err);
    throw err;
  } finally {
    client.release();
  }
}

createOrder("user_101", 49.99)
  .then(() => pool.end())
  .catch(() => process.exit(1));
