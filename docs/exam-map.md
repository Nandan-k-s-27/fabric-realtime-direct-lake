# Exam map

Both exams were updated on 19 October 2026. Check the current study guides before booking: [DP-600](https://learn.microsoft.com/en-us/credentials/certifications/resources/study-guides/dp-600), [DP-700](https://learn.microsoft.com/en-us/credentials/certifications/resources/study-guides/dp-700).

## DP-600

| Area | Weight | Where it is in this repository |
|---|---|---|
| Maintain a data analytics solution | 25 to 30% | Promotion and rules: [promotion.md](promotion.md), [`deploy/cli.py`](../deploy/cli.py). Row-level security: [`City Manager.tmdl`](../fabric/sm_operations.SemanticModel/definition/roles/City%20Manager.tmdl). Workspace roles: [promotion.md](promotion.md#who-may-do-what) |
| Prepare data | 45 to 50% | Shortcuts: [`shortcuts.metadata.json`](../fabric/lh_core.Lakehouse/shortcuts.metadata.json). Star schema: [`nb_gold`](../fabric/nb_gold.Notebook/notebook-content.py). Data quality: [`nb_silver`](../fabric/nb_silver.Notebook/notebook-content.py), [`nb_checks`](../fabric/nb_checks.Notebook/notebook-content.py). KQL: [`05_operations.kql`](../kql/05_operations.kql) |
| Implement and manage semantic models | 25 to 30% | Direct Lake on OneLake: [`expressions.tmdl`](../fabric/sm_operations.SemanticModel/definition/expressions.tmdl). Measures: [`Orders.tmdl`](../fabric/sm_operations.SemanticModel/definition/tables/Orders.tmdl). Best Practice Analyzer: [`nb_model_checks`](../fabric/nb_model_checks.Notebook/notebook-content.py) |

## DP-700

| Area | Weight | Where it is in this repository |
|---|---|---|
| Implement and manage an analytics solution | 30 to 35% | Git integration and pipeline: [`promote.yml`](../.github/workflows/promote.yml). Security: [architecture.md](architecture.md#security). Azure resources and custom role: [`azure.bicep`](../deploy/azure.bicep) |
| Ingest and transform data | 30 to 35% | Eventstream: [`eventstream.json`](../fabric/es_app_events.Eventstream/eventstream.json). Update policies: [`02_parsing.kql`](../kql/02_parsing.kql), [`03_policies.kql`](../kql/03_policies.kql). Materialized views: [`04_views.kql`](../kql/04_views.kql). Materialized lake views: [`nb_silver`](../fabric/nb_silver.Notebook/notebook-content.py) |
| Monitor and optimize | 30 to 35% | Alerts: [`ReflexEntities.json`](../fabric/act_operations.Reflex/ReflexEntities.json), [runbook.md](runbook.md). Capacity: [capacity-report.md](capacity-report.md) |
