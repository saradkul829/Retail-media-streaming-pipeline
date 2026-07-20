"""Autonomous monitoring agent for the streaming pipeline.

This is a genuine agent loop, not just an AI-answers-a-question script:

    OBSERVE  -- gather real metrics from Kafka and Snowflake
    DECIDE   -- hand those metrics to Claude and ask it to judge whether
                anything looks wrong, and if so, explain why in plain
                English
    ACT      -- if something's wrong, write a clear alert (to the
                terminal and to a log file); if everything's fine, log a
                quiet confirmation and move on

    ...then repeat, forever, on its own schedule -- no human has to
    trigger each check.

This is the key difference from query_layer.py (the NLP query layer built
earlier): that one only ever runs when a person asks it a question. This
one runs on its own, checking things nobody explicitly asked about right
now, and decides on its own whether something is worth flagging.

Requires:
    pip install anthropic

Usage:
    python agent.py                  # runs forever, checks every 60s
    python agent.py --interval 30    # check every 30s instead
    python agent.py --once           # run a single check and exit
"""

import argparse
import json
import time
from datetime import datetime, timezone

import anthropic

from checks import gather_all_metrics

MODEL = "claude-sonnet-5"
LOG_FILE = "agent_alerts.log"

SYSTEM_PROMPT = """You are a monitoring agent for a live, continuously-running ad-events
streaming pipeline (Kafka -> Spark Structured Streaming -> Snowflake).

You will be given a JSON snapshot of the pipeline's current metrics. Decide whether
anything looks wrong, using this judgment:

- kafka_reachable or snowflake_reachable being false is always a real problem -- say so
  clearly and simply.
- seconds_since_last_event over 120 means no new data has arrived in 2+ minutes --
  the pipeline may have stalled. Flag it.
- estimated_backlog over 500 means events are arriving faster than they're being
  processed. Flag it.
- Small backlog numbers (even a few hundred) are completely normal for a healthy
  pipeline processing in ~10-second batches -- do NOT flag normal, healthy numbers just
  because they're nonzero.

Respond with ONLY ONE of these two formats, nothing else:
  "OK: <one short sentence confirming things look healthy>"
  "ALERT: <clear, specific explanation of what's wrong and why it matters>"
"""


def ask_claude_to_judge(client: anthropic.Anthropic, metrics: dict) -> str:
    response = client.messages.create(
        model=MODEL,
        max_tokens=200,
        system=SYSTEM_PROMPT,
        messages=[{"role": "user", "content": json.dumps(metrics, indent=2)}],
    )
    return response.content[0].text.strip()


def run_check(client: anthropic.Anthropic):
    timestamp = datetime.now(timezone.utc).isoformat()

    # OBSERVE
    metrics = gather_all_metrics()

    # DECIDE
    judgment = ask_claude_to_judge(client, metrics)

    # ACT
    if judgment.startswith("ALERT"):
        message = f"[{timestamp}] {judgment}"
        print(f"\033[91m{message}\033[0m")  # red text in terminal
        with open(LOG_FILE, "a") as f:
            f.write(message + "\n")
    else:
        print(f"[{timestamp}] {judgment}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--interval", type=int, default=60, help="Seconds between checks")
    parser.add_argument("--once", action="store_true", help="Run a single check and exit")
    args = parser.parse_args()

    client = anthropic.Anthropic()  # reads ANTHROPIC_API_KEY from environment

    if args.once:
        run_check(client)
        return

    print(f"Monitoring agent started. Checking every {args.interval}s. Ctrl+C to stop.")
    try:
        while True:
            run_check(client)
            time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\nAgent stopped.")


if __name__ == "__main__":
    main()
