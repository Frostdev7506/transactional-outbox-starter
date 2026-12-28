# Transactional Outbox Pattern (Starter Repo)

Minimal, runnable example of the **Transactional Outbox Pattern** using **Node.js, TypeScript, PostgreSQL, and Apache Kafka**.

Solves the **Dual-Write Problem** in microservices without distributed transactions (2PC).

## How It Works
1. **Order Service (`src/order-service.ts`)** writes to `orders` and `outbox` inside **one ACID transaction**. Either both commit, or both roll back.

2. **Message Relay (`src/relay.ts`)** reads pending rows from `outbox` (`FOR UPDATE SKIP LOCKED`), publishes them to Kafka, and marks them `sent`.

3. **Idempotent Consumer (`src/consumer.ts`)** records each `event_id` in `processed_events` (`ON CONFLICT DO NOTHING`) to safely handle **at-least-once** delivery.

## Quick Start

```bash
# 1. Start PostgreSQL + Kafka
docker compose up -d

# 2. Install dependencies
npm install

# 3. Terminal 1: Start the idempotent consumer
npm run consumer

# 4. Terminal 2: Start the message relay
npm run relay

# 5. Terminal 3: Create an order + outbox event
npm run order
```

## Production Upgrade: Polling -> CDC

This starter uses a simple polling relay so you can run it in 30 seconds. In high-throughput production systems, replace `src/relay.ts` with a **Change Data Capture (CDC)** pipeline (like **Debezium** + Kafka Connect) that tails PostgreSQL's Write-Ahead Log (WAL) directly—eliminating polling load and cutting latency to milliseconds.
