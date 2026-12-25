# Runbook

- [When an alert fires](#when-an-alert-fires)
- [First setup in Fabric](#first-setup-in-fabric)
- [Demo](#demo-in-four-minutes)
- [Before the trial ends](#before-the-trial-ends)

## When an alert fires

| Alert | Rule | Look first at |
|---|---|---|
| Payment failure rate is high | City and provider: 30 or more attempts in 5 minutes, exceeding the per-provider baseline from `ProviderFailureBaseline()` (or fallback >10% / lower Wilson bound >6% during cold start) | One provider in every city, or one city with every provider? |
| A store stopped receiving orders | No order for 15 minutes where 7 or more were expected | One store, or a whole city? |
| Pipeline: minutes since newest event | More than 2 minutes | Eventstream metrics, then ingestion failures |
| Pipeline: rejected share | Above 1% in 10 minutes | `AppEventsRejected`, by reason |

Two signals have no Activator rule:

| Signal | Limit | Where it is checked |
|---|---|---|
| Gold freshness | 26 hours | `nb_checks`. Schedule it after the lake view refresh, with failure notifications on |
| Capacity use | 80% for 30 minutes | Capacity settings in the admin portal, under notifications |

### Payment failures

```kusto
// Compare current failures against each provider's learned baseline (and cold-start fallback).
PaymentFailureStatus()
| summarize attempts = sum(attempts), failures = sum(failures) by provider   // then: by city
| extend rate = round(todouble(failures) / attempts, 3)
| order by rate desc

// Inspect learned per-provider baseline vs fallback source.
ProviderFailureBaseline()
| project provider, baseline_rate, baseline_buckets, baseline_attempts   // no row: the fallback limits apply

// When did it start?
PaymentsPerMinute
| where minute > ago(1h) and city == "Bengaluru" and provider == "upi_fast"
| project minute, attempts, failures
| render timechart
```

- One provider, several cities: call the provider and consider hiding that payment option.
- One city, several providers: look at the app and the network there.

The rule sends one message when the breach starts. It fires again only after the rate has recovered.

### Silent store

`SilentStores()` lists them. A store stays listed until it sells again, or for 4 hours; after that it counts as closed. If every store is silent, the pipeline alert fires instead: `StoreStatus()` stays quiet when no store at all sends orders, and for 15 minutes after orders return.

### The live pipeline

```kusto
PipelineHealth()
.show ingestion failures | where FailedOn > ago(1h) | project FailedOn, Table, ErrorCode, Details
AppEventsRejected | where ingested_at > ago(1h) | summarize count() by reason   // "implausible event_time": a broken clock
RawIsAccountedFor()     // defaults to recent lookback; raw messages are deleted after 7 days
```

A message that is not valid JSON never reaches `AppEventsRaw`. It appears only in the ingestion failures.

The update policies are transactional. **An error in `ParseAppEvents()` stops all ingestion**, so test a change with `pytest tests/test_kql.py` before it is merged. To replay after a repair, within 7 days:

```kusto
.set-or-append AppEvents <| ParseAppEvents() | where ingested_at > datetime(2027-01-01T10:00)
```

Repeats do no harm: every count comes from `AppEventsUnique`.

### `nb_checks` fails

The message names the check and the number of bad rows. "Every order is in Silver or quarantine" means that a definition changed. "Quarantine below 1 percent" means that the source changed: read `quarantine.orders`, grouped by `failed_rules`.

## First setup in Fabric

Start the trial only when the local tests pass. It lasts 60 days, and it may be F4 rather than F64.

> **SHA-1 requirement:** Fabric Git Integration requires a **SHA-1** repository. If `git rev-parse --show-object-format` outputs `sha256`, recreate the repo as SHA-1 or use `opsdeploy release` instead (see [promotion.md](promotion.md#git-hash-format-constraint-sha-1-vs-sha-256)).

1. **Workspaces.** Create `ops-dev`, `ops-test` and `ops-prod` on the trial capacity (bash syntax; on PowerShell run `fab mkdir` once per stage):
   ```bash
   fab auth login
   for s in dev test prod; do fab mkdir "ops-$s.Workspace" -P capacityName=<trial capacity>; done
   ```
2. **Azure.** Deploy [`deploy/azure.bicep`](../deploy/azure.bicep). Pass `budgetStart` (e.g. `2027-01-01`) and `budgetEmail` when setting `capacityName`. The shortcut's identity may be a service principal or the workspace identity.
3. **ADLS connection.** In Fabric, *Manage connections*: create an ADLS Gen2 connection with that identity. Note its id.
4. **History.** `opsgen history --days 90`, then `opsgen upload --account <name>`. Keep `out/history/manifest.json`: it holds the right answers.
5. **Your values.** Record per-stage values in `fabric/vl_ops.VariableLibrary/valueSets/{dev,test,prod}.json` (non-secrets only). With `opsdeploy release` (this repository): put the storage account, connection id and alert recipient of each stage into the `replace_value` entries of `deploy/parameter.yml`, and leave the placeholders in the item files, because the rules search for them. With the deployment pipeline: replace `REPLACE-ACCOUNT` and `11111111-…` in `fabric/lh_core.Lakehouse/shortcuts.metadata.json`, and `ops-alerts@example.com` in `ReflexEntities.json`. Commit.
6. **Git** (SHA-1 only; otherwise run `opsdeploy release --stage dev`). Connect `ops-dev` to the repository, branch `main`, folder `fabric`. Update from Git.
7. **Model parameters.** Put dev's workspace id, lakehouse id and Eventhouse query URI into `expressions.tmdl` and commit. They are not secrets.
8. **Live events.** Open the custom endpoint of `es_app_events`, tab Kafka, and set:
   ```bash
   export EVENTSTREAM_BOOTSTRAP=<namespace>.servicebus.windows.net:9093
   export EVENTSTREAM_TOPIC=<topic name>
   export EVENTSTREAM_AUTH=entra          # or: sas, with KEY_VAULT_URL
   opsgen replay                          # the events that belong to the batch files
   ```
9. **Gold.** Wait until `bronze.app_events` shows rows, then `opsdeploy check --stage dev --manifest out/history/manifest.json`.
10. **Schedules.** Lake view refresh once a day on `lh_core`, `nb_checks` one hour later.
11. **Viewers.** Add rows to `gold.city_access`, add the people to the role *City Manager*, and check with "view as".
12. **Alerts.** The three rules arrive switched off. With `opsdeploy release`, set the `shouldRun` entry of the stage to `true` in `deploy/parameter.yml`, commit and release: a rule started only in the portal is switched off again by the next release. With the deployment pipeline, open `act_operations` and start them.
13. **Promotion.** With `fabric-cicd` (this repository, SHA-256): `opsdeploy release --stage test`, then `opsdeploy check --stage test`, and the same for `prod`. `release` stops when the checkout has uncommitted changes or `deploy/parameter.yml` still has placeholders for that stage. With the deployment pipeline (SHA-1 only): `opsdeploy create-pipeline`, `opsdeploy promote --to test --skip-checks`, add the [rules](promotion.md#variable-library-vl_ops-and-rules-per-stage), then promote again with checks.

Read `git diff` before each commit from the portal. Git integration exports whole item definitions.

## Demo in four minutes

1. `opsgen live --minutes 10 --fault-after 1 --spike Bengaluru/upi_fast`
2. Show the Real-Time Dashboard. Within five minutes the pair appears and Teams gets one message.
3. Open the report on the page Month: the same OneLake, no import.
4. Change a measure in `ops-dev`, commit, open the pull request and show the TMDL difference.

## Before the trial ends

The content is deleted 14 days after the trial. Git keeps the definitions, not the data or the evidence.

- [ ] Every workspace has no uncommitted changes
- [ ] Screenshots: dashboard during a spike, the three report pages, pipeline comparison, Activator history
- [ ] Capacity Metrics numbers copied, `opscap report` run
- [ ] Demo video recorded
- [ ] Paid capacity **Paused** (`opscap status` and the portal), or deleted with its resource group
