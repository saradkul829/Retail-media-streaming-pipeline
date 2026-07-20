"""Live event generator — the source of "live" data for the streaming pipeline.

This script never stops. Every fraction of a second, it invents one brand-new,
realistic ad event (an impression, a click, or a conversion) and immediately
publishes it to a Kafka topic. Nothing here is replayed from old data — every
event is generated fresh, right when it's created, which is what makes this a
genuine live stream rather than a replay of history.

WHY SYNTHETIC DATA: no free, public API exposes real advertiser-level ad click
and conversion data (that's proprietary to companies like Amazon/Google/Meta).
This generator produces realistic-looking traffic instead, so the streaming
architecture (Kafka -> Spark -> Snowflake -> Grafana) can be built and proven
correct without needing access to data that isn't publicly available. This is
a standard, honest technique — real engineers do this to test streaming
systems before real production traffic exists.

Usage:
    pip install kafka-python
    python producer.py
"""

import json
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer

KAFKA_BROKER = "localhost:9092"
TOPIC = "ad_events"

# A fixed pool of campaign IDs, so the same campaigns show up repeatedly over
# time (like real campaigns do), instead of every event being a one-off.
CAMPAIGNS = [f"campaign_{i}" for i in range(1, 21)]

# Realistic-ish funnel: most events are impressions, fewer are clicks,
# fewer still are conversions. Mirrors how real ad funnels behave.
EVENT_TYPE_WEIGHTS = {"impression": 0.85, "click": 0.13, "conversion": 0.02}


def make_event() -> dict:
    event_type = random.choices(
        population=list(EVENT_TYPE_WEIGHTS.keys()),
        weights=list(EVENT_TYPE_WEIGHTS.values()),
        k=1,
    )[0]

    # Only impressions and clicks carry a direct ad cost in this model;
    # conversions represent the resulting sale, not a media cost.
    cost = round(random.uniform(0.05, 0.75), 4) if event_type in ("impression", "click") else 0.0

    return {
        "event_id": str(uuid.uuid4()),
        "event_time": datetime.now(timezone.utc).isoformat(),
        "campaign": random.choice(CAMPAIGNS),
        "event_type": event_type,
        "cost": cost,
        "uid": f"user_{random.randint(1, 5000)}",
    }


def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    print(f"Publishing live events to Kafka topic '{TOPIC}'. Ctrl+C to stop.")

    count = 0
    try:
        while True:
            event = make_event()
            producer.send(TOPIC, value=event)
            count += 1
            if count % 50 == 0:
                print(f"  ...{count} events sent so far")
            # Random small delay so events arrive at an uneven, realistic pace
            # instead of a perfectly robotic interval.
            time.sleep(random.uniform(0.05, 0.3))
    except KeyboardInterrupt:
        print(f"\nStopped. Sent {count} events total.")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
