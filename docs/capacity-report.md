# Capacity report

**Status: not run yet.** It needs a paid F2 and F4 capacity for a few hours. The code is ready and tested against a fake Azure.

## Results

<!-- results:start -->
No run yet. This table is written by `opscap report`.
<!-- results:end -->

## How it is measured

`opscap experiment --sku F2`, then the same with `F4`. Each run does exactly this:

1. Resume the capacity and scale it to the size.
2. Send 30 minutes of events at 240 orders per minute, always the same ones, without faults.
3. Refresh the lake views once.
4. Ask the model 20 questions: 5 queries, 4 rounds. The first round counts as cold.
5. Pause straight away, and try one report query.
6. Resume, and time how long until that query works again.
7. Pause. This also happens when a step fails.

| Measure | Source |
|---|---|
| Event to table delay | `ingested_at - event_time` in `AppEvents`. The dashboard adds up to 30 seconds, its refresh interval |
| Gold refresh, report queries, pause and resume | Timed by the script |
| Capacity units | Capacity Metrics app, which keeps 14 days. Copy the number the same day |
| Bill after a pause | Azure Cost Management |

## What to expect

- **F2 and F4 have the same Direct Lake limits**: 300 million rows per table, 1,000 Parquet files per table, 10 GB on disk, 3 GB of memory. F4 can be faster under load, but it cannot hold a larger model.
- **A pause is not free.** Fabric spreads the cost of a job over time (smoothing). Pausing bills the part that is still open at once, and clears throttling.
- Price in Central India on 23 December 2026: F2 $0.40 and F4 $0.80 per hour (Azure Retail Prices API).

## Before you start

1. Deploy [`deploy/azure.bicep`](../deploy/azure.bicep) with a `capacityName`. It adds a budget alert and a role that can only read, scale, pause and resume.
2. Assign `ops-dev` to that capacity and load the history (see the [runbook](runbook.md)).
3. `az login` as yourself. A service principal cannot query a model that has row-level security over REST.
4. Set `AZURE_SUBSCRIPTION_ID`, `AZURE_RESOURCE_GROUP`, `FABRIC_CAPACITY_NAME` and the `EVENTSTREAM_*` settings.

Afterwards run `opscap status`, and confirm in the portal that the capacity says **Paused**.
