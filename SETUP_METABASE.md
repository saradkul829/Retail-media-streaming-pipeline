# Streaming Pipeline — Metabase Dashboard (Power BI-style)

Metabase has Snowflake support built in — no third-party plugin needed,
unlike the Grafana route. Runs on **port 3002** (3000 and 3001 are
already taken by other pieces of this project).

## 1. Put the file in your project folder

Same place as your other docker-compose files.

## 2. Start Metabase

```bash
docker compose -f docker-compose.metabase.yml up -d
```

First run takes a minute or two to download the image. Check it's up:
```bash
docker ps
```
You should see `openpipeline-metabase` running.

## 3. First-time setup

Open `http://localhost:3002` in your browser. Metabase walks you through
a setup wizard:
1. Pick a language
2. Create your own admin account (name, email, password — this is just
   local to your machine, doesn't need to be real)
3. When it asks "Add your data," you can skip this step for now (click
   "I'll add my data later") — we'll add Snowflake properly in the next
   step so we can configure it exactly right.

## 4. Connect Snowflake

1. Click the **gear icon** (top-right) → **Admin settings**
2. **Databases** → **Add a database**
3. Choose **Snowflake** from the list
4. Fill in:
   - **Display name**: `OpenPipeline Streaming`
   - **Account**: `eucexix-ng48814`
   - **Username**: your Snowflake username
   - **Password**: your Snowflake password
   - **Warehouse**: `COMPUTE_WH`
   - **Database name**: `OPENPIPELINE_STREAMING`
   - **Schema**: `LIVE` (or leave blank to see all schemas)
   - **Role**: `ACCOUNTADMIN`
5. Click **Save**. Metabase will test the connection and, if successful,
   automatically scan the database and find your tables.

## 5. Explore your data (the Power BI-style self-serve part)

1. Click **"Browse data"** (top nav) → find **OpenPipeline Streaming** →
   click into `CAMPAIGN_KPIS_LIVE` or `AD_EVENTS`
2. Metabase shows the raw table immediately — this is the same
   "just click around and explore" experience Power BI gives
   non-technical users.

## 6. Build a dashboard

1. Click **+ New** (top-right) → **Dashboard**. Name it "Live Campaign
   Performance."
2. Click **+ New** → **Question** to build your first chart:
   - Pick **OpenPipeline Streaming** as the data source
   - Pick the `CAMPAIGN_KPIS_LIVE` table
   - Use the visual query builder (or click **"View SQL"** on the
     bottom-right to write raw SQL instead) — try:
     ```sql
     SELECT campaign, SUM(spend) AS total_spend, SUM(clicks) AS total_clicks
     FROM campaign_kpis_live
     GROUP BY campaign
     ORDER BY total_spend DESC
     ```
   - Pick a visualization (bar chart works well for "spend by campaign")
   - Save it, then **add it to your dashboard**
3. Repeat for a few more charts — e.g. CTR over time (line chart), or a
   simple table of the most recent raw events.

## 7. Make it auto-refresh (the "live" part)

On the dashboard itself, click the **clock icon** in the top toolbar and
set **auto-refresh** to something like every minute. Metabase will
re-run the queries on that interval, so the dashboard updates itself as
new data streams in from Spark.

## What to know for interviews

- **Why Metabase here instead of Grafana**: Metabase and Power BI solve
  the same problem — self-serve business intelligence, letting
  non-technical stakeholders explore data and build their own charts.
  Grafana is built for infrastructure/systems monitoring instead. Since
  this project's audience is "marketing/business stakeholders asking
  about campaign performance," Metabase is the better-fitting tool, not
  just an easier setup.
- **Native Snowflake support**: unlike Grafana (which needed a
  community-built plugin since the official one is paid), Metabase
  ships with Snowflake support out of the box — a real practical
  difference between the two tools worth mentioning if asked why you
  picked one over the other.
- **This is genuinely close to how a real company would let a marketing
  team check campaign performance** — no SQL knowledge required to use
  the dashboard once it's built, even though real SQL and a real
  streaming pipeline power it underneath.
