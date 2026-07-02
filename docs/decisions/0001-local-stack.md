# 0001: Local Prototype Stack

## Decision

Use Bun, Hono, KafkaJS, PostgreSQL, and local Redpanda through Docker Compose.

## Why

This keeps the prototype small while preserving the architectural seams from the handoff: Kafka-compatible partitioning, PostgreSQL projection, SSE, and separate notification policy/delivery workers.

## Consequences

KafkaJS is used because it is a maintained pure-JavaScript client that runs under Bun for this prototype. Railway Kafka hosting remains undecided until the local slice is verified.
