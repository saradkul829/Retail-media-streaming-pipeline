# Streaming Pipeline — Part 2: Spark Consumer -> Snowflake

This is the piece that reads continuously from Kafka, computes rolling
per-campaign KPIs, and writes both raw events and KPIs into Snowflake —
live, as data streams in.

## 1. Install Java (Spark requires it — it's written in Scala/JVM)

```bash
brew install openjdk@17
```

Then link it so your shell can find it:
```bash
sudo ln -sfn /opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk /Library/Java/JavaVirtualMachines/openjdk-17.jdk
echo 'export JAVA_HOME=$(/usr/libexec/java_home -v17)' >> ~/.zshrc
source ~/.zshrc
```

Confirm it worked:
```bash
java -version
```
Should print something mentioning "17".

## 2. Install PySpark (pinned to match the Kafka/Snowflake connector versions below)

In the same folder as your Kafka files, with the venv active:
```bash
pip install pyspark==3.5.1
```

## 3. Put `spark_consumer.py` in the same folder

Same place as `docker-compose.yml` and `producer.py`.

## 4. Set your Snowflake credentials as environment variables

Never hardcode these in the script. In your terminal:
```bash
export SNOWFLAKE_ACCOUNT=EUCEXIX-MO34432
export SNOWFLAKE_USER=your_snowflake_username
export SNOWFLAKE_PASSWORD=your_snowflake_password
```
(These are the username/password you set when signing up for Snowflake —
not your ID.me or Anthropic credentials, a separate account.)

## 5. Make sure Kafka + the producer are still running

You should still have two terminal tabs going from Part 1: one running
`python producer.py`, one that had the console consumer (safe to Ctrl+C
that one now — Spark will take over as the "consumer").

## 6. Run the Spark consumer

This is a long command because it needs to download the Kafka and
Snowflake connector libraries the first time — that's normal, give it a
minute or two on the first run:

```bash
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,net.snowflake:spark-snowflake_2.12:2.16.0-spark_3.5,net.snowflake:snowflake-jdbc:3.16.1 \
  spark_consumer.py
```

You should see:
```
Streaming started. Writing raw events + rolling KPIs to Snowflake every 10s.
Ctrl+C to stop.
```
Leave this running.

## 7. Verify it's actually working — check Snowflake

Go back to your Snowflake worksheet (app.snowflake.com) and run:
```sql
SELECT * FROM openpipeline_streaming.live.ad_events ORDER BY event_time DESC LIMIT 10;

SELECT * FROM openpipeline_streaming.live.campaign_kpis_live ORDER BY window_start DESC LIMIT 10;
```
Run these a couple of times, a bit apart — you should see new rows
appearing each time, since new data is landing every ~10 seconds. That's
the "live" part actually working, visible directly in Snowflake.

## What to know for interviews

- **Tumbling windows**: the 30-second KPI windows don't overlap — each
  event belongs to exactly one window, based on when it happened
  (`event_time`), not when Spark happened to process it. This matters
  because it means KPIs reflect real-world timing even if Spark falls
  behind briefly.
- **Watermarking** (`withWatermark("event_time", "1 minute")`): tells
  Spark "I'll wait up to 1 minute for late-arriving events before I
  consider a window finalized." This handles the real-world case where
  events don't always arrive in perfect order — a genuine streaming
  systems concept, not just a formality.
- **foreachBatch**: Snowflake doesn't have a native "streaming sink" the
  way some databases do, so Spark hands us small batches of new data
  periodically (every 10 seconds here) and we write each batch with a
  normal batch write. This is the standard pattern for writing streaming
  data into a system that's fundamentally batch-oriented.
- **Why raw events AND aggregated KPIs, both:** the raw `ad_events` table
  is the source of truth (nothing lost), while `campaign_kpis_live` is a
  pre-computed, fast-to-query summary for dashboards — a very standard
  "raw layer + serving layer" pattern in real data engineering.

## Troubleshooting

- If `spark-submit` isn't found after `pip install pyspark`, try
  `python -m pyspark.submit ...` or make sure the venv's `bin/` folder
  is on your PATH.
- If Spark can't reach Kafka, double check Kafka is still running:
  `docker ps` should show `openpipeline-kafka` as "Up".
- If Snowflake writes fail with an auth error, double-check the three
  `SNOWFLAKE_*` environment variables are set correctly in *this*
  terminal tab (they don't carry over between tabs — set them fresh in
  whichever tab you run `spark-submit` from).
