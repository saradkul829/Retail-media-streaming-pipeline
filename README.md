# Retail Media Streaming Pipeline

Real-time extension of the retail media attribution pipeline. Simulates
live ad events, streams them through Kafka, processes them continuously
with Spark Structured Streaming, lands results in Snowflake, and
visualizes them in a self-service Metabase dashboard.

## Components
- `producer.py` — synthetic live ad-event generator, publishes to Kafka
- `docker-compose.yml` — runs Kafka locally
- `spark_consumer.py` — Spark Structured Streaming job: reads Kafka,
  computes rolling per-campaign KPIs, writes to Snowflake
- `docker-compose.metabase.yml` — runs Metabase, connected to Snowflake
- `agent.py` / `checks.py` — autonomous monitoring agent: observes
  pipeline health (Kafka backlog, Snowflake freshness), uses Claude to
  judge whether something's wrong, and alerts if so

## Setup
See the individual SETUP_*.md files for step-by-step instructions for
each component, in order: PART1 (Kafka + producer) → PART2 (Spark) →
METABASE (dashboard) → AGENT (monitoring).
