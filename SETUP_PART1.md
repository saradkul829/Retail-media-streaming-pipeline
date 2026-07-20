# Streaming Pipeline — Part 1: Kafka + Live Event Generator

We're building this in stages so each piece is verified working before adding
the next. This first stage: get Kafka running locally, and get real live
events flowing into it.

## 1. Put these files somewhere new (separate from the batch pipeline)

Create a new folder, e.g. on your Desktop:
```bash
mkdir -p ~/Desktop/openpipeline-streaming
```
Copy `docker-compose.yml` and `producer.py` into that folder.

## 2. Start Kafka

In a terminal, in that new folder:
```bash
cd ~/Desktop/openpipeline-streaming
docker compose up -d
```
The `-d` means "detached" — it runs in the background instead of taking over
your terminal window. Give it about 15-20 seconds to fully start.

Check it's actually running:
```bash
docker ps
```
You should see a container named `openpipeline-kafka` with status "Up".

## 3. Create a Python environment for this new project

Separate from the batch pipeline's `.venv`, since this is a different project:
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install kafka-python
```

## 4. Run the live event generator

```bash
python producer.py
```

You should see:
```
Publishing live events to Kafka topic 'ad_events'. Ctrl+C to stop.
  ...50 events sent so far
  ...100 events sent so far
```
This means real, brand-new events are being generated and published to Kafka,
continuously, right now. Leave this running in its own terminal window/tab —
like the Dagster pattern, this needs its own dedicated window.

## 5. Verify the events are really landing in Kafka

Open a **second** terminal tab (keep the producer running in the first),
`cd` into the same folder, and run:
```bash
docker exec -it openpipeline-kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic ad_events \
  --from-beginning
```
You should see a live stream of JSON events scrolling by, one per line, e.g.:
```json
{"event_id": "...", "event_time": "...", "campaign": "campaign_7", "event_type": "impression", "cost": 0.34, "uid": "user_1821"}
```
Press Ctrl+C to stop watching (this doesn't stop the producer, just this view).

## What to know for interviews

- **This uses KRaft mode**, Kafka's newer built-in coordination system — older
  Kafka setups needed a separate tool called Zookeeper alongside Kafka; modern
  Kafka doesn't require that anymore, which is worth knowing if asked "how did
  you run Kafka" since a lot of older tutorials still show the Zookeeper way.
- **Why events arrive at random intervals** (0.05-0.3 seconds apart) instead
  of a fixed rhythm: real traffic doesn't arrive on a metronome, so this
  avoids the pipeline looking artificially clean.
- **The funnel weights** (85% impressions, 13% clicks, 2% conversions) mirror
  how real ad funnels behave — most people who see an ad don't click it, and
  most who click don't buy.

## Next stage (once this is confirmed working)

Once you've confirmed events are flowing into Kafka, the next piece is a
Spark Structured Streaming job that reads continuously from this topic,
calculates rolling KPIs, and writes the results into the Snowflake tables
we already created. Let me know once steps 1-5 above are working.
