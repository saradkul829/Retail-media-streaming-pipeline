# Autonomous Monitoring Agent

This is the genuinely "agentic" piece: a script that runs on its own,
checks the pipeline's health on a schedule, and uses Claude to *decide*
whether something's wrong -- without a person asking it to check.

## 1. Put the files somewhere

```bash
mkdir -p ~/Desktop/openpipeline-agent
```
Copy `checks.py` and `agent.py` in.

## 2. Install dependencies

```bash
cd ~/Desktop/openpipeline-agent
python3 -m venv .venv
source .venv/bin/activate
pip install anthropic snowflake-connector-python kafka-python
```

## 3. Set your credentials

```bash
export SNOWFLAKE_ACCOUNT=eucexix-ng48814
export SNOWFLAKE_USER=your_snowflake_username
export SNOWFLAKE_PASSWORD='your_password'
export ANTHROPIC_API_KEY=your_anthropic_key
```

## 4. Make sure the pipeline is actually running

The agent is only interesting to watch if there's a real pipeline to
watch. Confirm Kafka, the producer, and the Spark job are all still
running (`docker ps`, and check your other terminal tabs).

## 5. Run the agent

```bash
python agent.py
```

You'll see a line printed every 60 seconds, either:
```
[2026-07-20T...] OK: Pipeline is healthy -- events flowing, backlog normal.
```
in normal white text, or, if something's actually wrong:
```
[2026-07-20T...] ALERT: No new events in 185 seconds -- pipeline may have stalled.
```
printed in red, and also saved to `agent_alerts.log` so you have a
record even after the terminal closes.

**To actually see it catch a real problem**, try stopping the Spark job
(Ctrl+C in its terminal) while the agent keeps running — within a couple
of check cycles, the agent should notice events have stopped arriving
and raise a real ALERT, entirely on its own.

## Run a single check instead of looping forever

```bash
python agent.py --once
```

## Change the check frequency

```bash
python agent.py --interval 30
```

## What to know for interviews — this is the important part

This script is a genuine example of the **observe → decide → act** loop
that defines an agent, as opposed to a simple "ask AI a question" script:

- **Observe**: `gather_all_metrics()` in `checks.py` pulls real data from
  Kafka and Snowflake — not asking Claude anything yet, just collecting
  facts.
- **Decide**: the metrics get handed to Claude with clear judgment
  criteria in the system prompt (what counts as "stalled," what counts
  as "normal backlog"). Claude makes an actual judgment call here — it's
  not just formatting numbers into a sentence, it's deciding whether
  they're a problem.
- **Act**: based on that judgment, the script does something different
  — printing red vs. white text, writing to a log file or not. A real
  consequence follows from the decision.
- **Loop, autonomously**: this repeats on a timer, forever, without
  anyone asking a question each time. That's the actual technical
  definition of "agentic" — not just "uses an LLM," but "runs a
  perceive-decide-act cycle on its own."

**How this differs from `query_layer.py`** (the earlier NLP layer): that
one is reactive — a human asks, Claude answers, done. This one is
proactive — it runs on its own schedule and decides, unprompted, whether
something is worth telling a human about. Being able to clearly explain
that distinction is exactly the kind of thing that separates "I used AI"
from "I built an agent" in an interview.

**One limitation worth being upfront about**: this only sends
*aggregated numbers* to Claude, not raw event data — so there's no
privacy/data-exposure concern, but it also means Claude's judgment is
only as good as the metrics it's given. A more advanced version could
have the agent pull recent error logs too, for richer context.
