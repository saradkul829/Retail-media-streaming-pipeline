"""Spark Structured Streaming consumer.

Reads the live event stream from Kafka continuously, does two things with
it, forever, as new events arrive:

  1. Writes every raw event into Snowflake's `ad_events` table (the full,
     unaggregated log — useful for later analysis, debugging, or replay).
  2. Computes rolling KPIs per campaign over a sliding time window (e.g.
     "in the last 30 seconds, how many impressions/clicks/conversions did
     campaign_7 get, and what's its CTR/CPC right now?") and writes those
     into `campaign_kpis_live` — this is what a live dashboard (Grafana)
     would point at.

Why "windowed" instead of "all-time totals": in a real-time system, you
usually care about *recent* performance ("how is this campaign doing right
now"), not a single number since the beginning of time. Spark's windowing
is built exactly for this — it buckets events by the time they arrived and
aggregates within each bucket.

Requires:
    pip install pyspark
    Java 17 (Spark needs a JVM — see SETUP_PART2.md)

Run with:
    spark-submit \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,net.snowflake:spark-snowflake_2.12:2.16.0-spark_3.5,net.snowflake:snowflake-jdbc:3.16.1 \
      spark_consumer.py
"""

import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, window, count, sum as spark_sum, when, avg, current_timestamp
)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

KAFKA_BROKER = "localhost:9092"
TOPIC = "ad_events"

# Pull Snowflake credentials from environment variables rather than hardcoding
# them in the script — same reasoning as the Claude API key earlier: never
# commit real credentials to code or git.
SNOWFLAKE_OPTIONS = {
    "sfURL": f"{os.environ['SNOWFLAKE_ACCOUNT']}.snowflakecomputing.com",
    "sfUser": os.environ["SNOWFLAKE_USER"],
    "sfPassword": os.environ["SNOWFLAKE_PASSWORD"],
    "sfDatabase": "OPENPIPELINE_STREAMING",
    "sfSchema": "LIVE",
    "sfWarehouse": "COMPUTE_WH",
    "sfRole": "ACCOUNTADMIN",
}

# Matches the shape produced by producer.py.
EVENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_time", TimestampType()),
    StructField("campaign", StringType()),
    StructField("event_type", StringType()),
    StructField("cost", DoubleType()),
    StructField("uid", StringType()),
])


def write_to_snowflake(df, table_name: str):
    """Small helper: write a batch DataFrame into a Snowflake table."""
    (
        df.write.format("net.snowflake.spark.snowflake")
        .options(**SNOWFLAKE_OPTIONS)
        .option("dbtable", table_name)
        .mode("append")
        .save()
    )


def main():
    spark = SparkSession.builder.appName("openpipeline-streaming").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")  # Spark's default logging is very noisy

    # 1. Read the raw stream from Kafka. Kafka delivers messages as raw
    #    bytes, so we cast the value to a string, then parse it as JSON
    #    using the schema defined above.
    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    events = raw_stream.select(
        from_json(col("value").cast("string"), EVENT_SCHEMA).alias("data")
    ).select("data.*")

    # 2. Write every raw event to Snowflake's ad_events table, in small
    #    batches, as they arrive. foreachBatch is how Structured Streaming
    #    writes to sinks (like Snowflake) that don't have native streaming
    #    support — Spark hands us a regular batch DataFrame every trigger
    #    interval, and we write it however we like.
    raw_events_query = (
        events.writeStream.foreachBatch(
            lambda batch_df, batch_id: write_to_snowflake(batch_df, "AD_EVENTS")
        )
        .outputMode("append")
        .trigger(processingTime="10 seconds")
        .start()
    )

    # 3. Compute rolling KPIs: a 30-second tumbling window, per campaign.
    #    "Tumbling" means non-overlapping, back-to-back windows (0-30s,
    #    30-60s, 60-90s, ...) — each event belongs to exactly one window,
    #    based on its own event_time.
    kpis = (
        events.withWatermark("event_time", "1 minute")
        .groupBy(window(col("event_time"), "30 seconds"), col("campaign"))
        .agg(
            count(when(col("event_type") == "impression", True)).alias("impressions"),
            count(when(col("event_type") == "click", True)).alias("clicks"),
            count(when(col("event_type") == "conversion", True)).alias("conversions"),
            spark_sum("cost").alias("spend"),
        )
        .withColumn(
            "ctr",
            when(col("impressions") > 0, col("clicks") / col("impressions")).otherwise(0.0),
        )
        .withColumn(
            "cpc",
            when(col("clicks") > 0, col("spend") / col("clicks")).otherwise(0.0),
        )
        .select(
            col("campaign"),
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("impressions"),
            col("clicks"),
            col("conversions"),
            col("spend"),
            col("ctr"),
            col("cpc"),
        )
    )

    kpis_query = (
        kpis.writeStream.foreachBatch(
            lambda batch_df, batch_id: write_to_snowflake(batch_df, "CAMPAIGN_KPIS_LIVE")
        )
        .outputMode("update")
        .trigger(processingTime="10 seconds")
        .start()
    )

    print("Streaming started. Writing raw events + rolling KPIs to Snowflake every 10s.")
    print("Ctrl+C to stop.")

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
