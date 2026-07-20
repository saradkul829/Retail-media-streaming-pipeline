"""Shared pipeline health-check logic.

Both the MCP server (mcp_server.py, for interactive questions via Claude
Code) and the monitoring agent (agent.py, for autonomous background
checks) call these same functions. One source of truth for "how do we
check if the pipeline is healthy" -- neither file re-implements the logic.
"""

import os
import snowflake.connector
from kafka import KafkaConsumer, TopicPartition

KAFKA_BROKER = "localhost:9092"
KAFKA_TOPIC = "ad_events"


def snowflake_query(sql: str):
    conn = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        warehouse="COMPUTE_WH",
        database="OPENPIPELINE_STREAMING",
        schema="LIVE",
        role="ACCOUNTADMIN",
    )
    try:
        cur = conn.cursor()
        cur.execute(sql)
        return cur.fetchall()
    finally:
        conn.close()


def kafka_total_messages() -> int:
    """Total messages ever produced to the topic, across all partitions."""
    consumer = KafkaConsumer(bootstrap_servers=KAFKA_BROKER)
    try:
        partitions = consumer.partitions_for_topic(KAFKA_TOPIC)
        if not partitions:
            return 0
        tps = [TopicPartition(KAFKA_TOPIC, p) for p in partitions]
        end_offsets = consumer.end_offsets(tps)
        return sum(end_offsets.values())
    finally:
        consumer.close()


def snowflake_row_count(table_name: str) -> int:
    return snowflake_query(f"SELECT count(*) FROM {table_name}")[0][0]


def most_recent_event_age_seconds():
    """Seconds since the most recent event landed in Snowflake, plus the
    raw timestamp. Returns (seconds_ago, timestamp) or (None, None) if the
    table is empty."""
    result = snowflake_query(
        "SELECT max(event_time), "
        "datediff('second', max(event_time), current_timestamp()) "
        "FROM ad_events"
    )
    if not result or result[0][0] is None:
        return None, None
    last_event_time, seconds_ago = result[0]
    return seconds_ago, last_event_time


def gather_all_metrics() -> dict:
    """Collect every metric the agent (or MCP server) cares about into one
    dict. Any individual check that fails is recorded as an error rather
    than crashing the whole collection -- a partial failure (e.g. Kafka
    down but Snowflake fine) is itself useful information."""
    metrics = {}

    try:
        metrics["kafka_reachable"] = True
        metrics["kafka_total_messages"] = kafka_total_messages()
    except Exception as e:
        metrics["kafka_reachable"] = False
        metrics["kafka_error"] = str(e)

    try:
        metrics["snowflake_reachable"] = True
        metrics["ad_events_row_count"] = snowflake_row_count("ad_events")
        metrics["campaign_kpis_live_row_count"] = snowflake_row_count("campaign_kpis_live")
        seconds_ago, last_event_time = most_recent_event_age_seconds()
        metrics["seconds_since_last_event"] = seconds_ago
        metrics["last_event_time"] = str(last_event_time) if last_event_time else None
    except Exception as e:
        metrics["snowflake_reachable"] = False
        metrics["snowflake_error"] = str(e)

    if metrics.get("kafka_reachable") and metrics.get("snowflake_reachable"):
        metrics["estimated_backlog"] = (
            metrics["kafka_total_messages"] - metrics["ad_events_row_count"]
        )

    return metrics
