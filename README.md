# Live Operations on Microsoft Fabric: Real-Time Events and Direct Lake Reporting

An operations view for a quick-commerce app. Live events answer "is something going wrong right now?" within a minute. Daily files answer "how did we do last month?" from the same OneLake, without an import copy in the report.

| Speed | Question | Answered by |
|---|---|---|
| Live | Is the payment failure rate rising in a city or with a provider? | KQL, Teams alert |
| Live | Which stores have stopped receiving orders? | KQL, Teams alert |
| Daily | Net revenue, average order value and repeat rate by city and month | Direct Lake report |
| Daily | Does slow delivery reduce the chance of a second order? | Direct Lake report |

> **What has run, and what has not.** The KQL runs on Microsoft's Kusto emulator, the notebooks on local Spark and the events through a local Kafka, all checked against totals the generator computes on its own. **Nothing has been deployed to a Fabric workspace yet.** The item definitions pass Microsoft's schemas and TMDL parser, and the deployment code is tested against a fake API.

## Architecture

```mermaid
flowchart LR
  GEN["Python generator"] -->|"Kafka protocol"| ES["Eventstream"]
  GEN -->|"daily files"| ADLS[("ADLS Gen2")]
  ES --> EH["Eventhouse<br/>parse, reject, dedupe"]
  EH --> DASH["Real-Time Dashboard"]
  EH --> ACT["Activator alert"]
  ADLS -->|"shortcut, no copy"| LH["Lakehouse<br/>Bronze, Silver, Gold"]
  EH -->|"OneLake availability"| LH
  LH -->|"Direct Lake"| SM["Semantic model"] --> PBI["Power BI report"]
```

Items, decisions and what changed from the first plan: [docs/architecture.md](docs/architecture.md).

## Run it on a laptop

You need [uv](https://docs.astral.sh/uv/), Docker with 4 GB of memory, and Java 17 or 21 for the batch path. No Azure account.

```bash
uv sync --all-extras --group spark
```

**Live path.** Terminal 1 plays Eventstream and the Activator:

```bash
docker compose up -d --wait
uv run opslocal live --minutes 8
```

When it prints `ready`, terminal 2 sends events and breaks one provider in one city after two minutes:

```bash
uv run opsgen live --minutes 7 --spike Bengaluru/upi_fast
```

The alert appears in terminal 1. `opsgen` keeps running for up to 8 minutes longer to deliver its late events; use `--late 0` to avoid that.

**Batch path.** Builds Gold with the same notebooks Fabric runs, and compares it with the generator's totals:

```bash
uv run opsgen history --days 60 --customers 3000 --out out/history
uv run opslocal gold --data out/history
```

Every fault has a switch: `--duplicates`, `--late`, `--missing-fields`, `--spike`, `--silent-store`, and `--defects` for the files. The same seed always gives the same data.

## Run it in Fabric

Follow [First setup in Fabric](docs/runbook.md#first-setup-in-fabric). Note that Fabric Git Integration requires a **SHA-1** repository; see [docs/promotion.md](docs/promotion.md#git-hash-format-constraint-sha-1-vs-sha-256).

| Command | What it does |
|---|---|
| `opsgen upload` | Copies the daily files to ADLS |
| `opsdeploy release --stage <dev\|test\|prod>` | Publishes the committed checkout with `fabric-cicd`. Used here, because this repository is SHA-256 |
| `opsdeploy check --stage <dev\|test\|prod>` | Applies the lake views and runs the data and model tests |
| `opsdeploy create-pipeline`, `sync`, `promote` | The same with Fabric's deployment pipeline, for SHA-1 repositories: [docs/promotion.md](docs/promotion.md) |
| `opscap experiment` | The F2 and F4 test, including pause and resume: [docs/capacity-report.md](docs/capacity-report.md) |

## What was measured

**Locally, on 23 December 2026:**

| Check | Result |
|---|---|
| Spike to alert, in real time through Kafka (target: 5 minutes) | One alert after 82 seconds, rules checked every 60 seconds |
| Messages in that run | 6,089 received = 6,072 parsed + 17 rejected |
| Ten minutes of normal trade | No alert |
| Gold against the generator: 60 days, 5,309 orders | 14 of 14 totals equal, 18 of 18 data checks pass |
| Broken rows | All set aside in `quarantine.orders`, each with the failed rule |

**In Fabric: nothing yet.** These need a workspace, and the last ones a paid F2 and F4 for a few hours:

| Measure | Trial | F2 | F4 |
|---|---|---|---|
| Event to dashboard delay, p50 and p95 | not measured | not measured | not measured |
| Highest steady event rate | not measured | not measured | not measured |
| Gold refresh time | not measured | not measured | not measured |
| Report page load, cold and warm | not measured | not measured | not measured |
| Spike to alert time | not measured | not measured | not measured |
| Capacity units used by the fixed workload | not measured | not measured | not measured |
| Amount billed after a pause | n/a | not measured | not measured |

Local speed says nothing about Fabric, and the emulator's licence forbids benchmarks, so no local timings are given beyond the alert.

## Tests

| Command | Needs | Checks |
|---|---|---|
| `pytest -n auto --dist loadgroup -m "not kusto and not kafka and not spark and not fabric"` | nothing | Generator, item definitions, deployment and capacity code |
| `pytest -n 4 --dist loadgroup -m "kusto or kafka"` | `docker compose up -d --wait` | Raw = parsed + rejected, no duplicates, one alert per incident |
| `pytest -m spark` | Java | Gold equals the generator's totals, and the checks catch damage |
| `dotnet run tests/tmdl/check.cs` | .NET 10 SDK | The semantic model loads in Microsoft's parser |
| `pytest -m fabric` | A workspace | The live path in Fabric. Runs after a merge |

On a laptop with 8 GB, do not run the container and the Spark tests together: stop the containers before the Spark tests.

## Layout

```text
generator/   events and daily files from one simulation, with fault injection
fabric/      item definitions, synced by Fabric Git integration
kql/         tables, functions, policies and views, in order
local/       stand-ins for Fabric: Kusto client, Activator, notebook runner
deploy/      promotion commands, fabric-cicd parameters, Azure template
capacity/    the capacity experiment and its results
tests/       see above
docs/        architecture, promotion, runbook, capacity report, exam map
```

## What I would change next

- Run the capacity experiment and fill in its report.
- Vendor the official Variable Library JSON schemas in `tests/schemas/` once online, and migrate the remaining portal rules when Fabric adds native Variable Library binding for Direct Lake semantic models.
- Exercise the new `ProviderFailureBaseline()` per-provider alert threshold against a live Fabric Eventhouse.
