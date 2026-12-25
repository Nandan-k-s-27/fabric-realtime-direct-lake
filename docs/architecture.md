# Architecture

```mermaid
flowchart LR
  GEN["Python generator"] -->|"Kafka protocol"| ES["es_app_events<br/>custom endpoint"]
  GEN -->|"daily Parquet files"| ADLS[("ADLS Gen2<br/>landing")]
  subgraph rt["Live path: seconds"]
    ES --> RAW["AppEventsRaw"]
    RAW -->|"update policy"| EV["AppEvents"]
    RAW -->|"update policy"| REJ["AppEventsRejected"]
    EV --> U["AppEventsUnique"] --> PPM["PaymentsPerMinute"]
    PPM --> DASH["rtd_operations"]
    PPM --> ACT["act_operations<br/>Teams alert"]
  end
  subgraph batch["Batch path: daily"]
    ADLS -->|"shortcut, no copy"| BR["bronze"]
    EV -->|"OneLake availability<br/>and shortcut"| BR
    BR --> SI["silver"] --> GO["gold"]
    SI -.->|"bad rows and the reason"| Q["quarantine"]
    GO -->|"Direct Lake on OneLake"| SM["sm_operations"]
  end
  PPM -->|"DirectQuery, two live tables"| SM
  SM --> RPT["rpt_operations<br/>Now, Month, Store detail"]
```

## Items

| Item | What it does |
|---|---|
| `es_app_events` | Eventstream. Receives events on a custom endpoint and writes the untouched message to `AppEventsRaw` |
| `eh_ops` | Eventhouse and KQL database. Source of truth for its schema: [`kql/`](../kql) |
| `rtd_operations` | Real-Time Dashboard, refreshed every 30 seconds |
| `act_operations` | Activator with three rules: payment failures, silent store, pipeline health |
| `lh_core` | Lakehouse with the schemas `bronze`, `silver`, `quarantine` and `gold` |
| `nb_silver`, `nb_gold` | Define the materialized lake views. The lakehouse schedule refreshes them |
| `nb_checks` | Data tests. With the generator's manifest it also compares totals |
| `nb_model_checks` | Best Practice Analyzer, DAX with known answers, row-level security |
| `sm_operations` | Semantic model in TMDL: Direct Lake over Gold, plus two live DirectQuery tables |
| `rpt_operations` | Report with three pages |

## Decisions

| Decision | Why | What it costs |
|---|---|---|
| Eventhouse for live questions, lakehouse for history | Seconds-old data by minute is a KQL question. Joins over months are a Delta question | Two engines to know |
| Shortcuts, not copies | One copy to secure and to delete | Access depends on the source and on the identity in the connection |
| `AppEvents` exposed in OneLake | Gold reuses live payments without a second pipeline | OneLake gets the table, not the view on top, so Silver removes duplicates again |
| Direct Lake **on OneLake** | No scheduled import, and no silent fallback to DirectQuery | Each model size limit is a hard stop, not a slowdown |
| Raw messages kept for 7 days | A parsing mistake can be replayed | Storage for one extra copy, briefly |
| Bad rows set aside, not dropped | `silver.orders_typed = silver.orders + quarantine.orders`, so a difference in totals can be explained | One extra view |

## Differences from the first plan

Building it showed that some of the first ideas do not hold. These are deliberate changes.

| First plan | Now | Reason |
|---|---|---|
| Alert when 30 attempts and more than 10% fail | The same, and the lower end of the Wilson interval must be above 6% | With 30 attempts, a healthy provider at 3% crosses 10% by chance in 1.2% of windows. Many pairs checked every minute turn that into regular false pages |
| Alert query returns only breaches | It returns every pair with `is_breach` 0 or 1 | A rule that fires when a value *becomes* 1 must see the 0 in between, or it never fires again |
| A silent store is judged by the hour before now | By the hour before its last order | The first version forgot the store's normal trade while it was silent, so the alert ended without a repair |
| Any readable time is accepted | Only 2020 to tomorrow | One event from the year 9999 would stretch `gold.dim_date` over 8,000 years |
| Default ingestion batching | 10 seconds | The default window of 5 minutes would use the whole alert budget |
| `CAST` in Silver | `TRY_CAST` | A `CAST` error returns NULL or stops the refresh, depending on the ANSI setting of the runtime |
| One reject reason | Four | "Which field is missing" is the first question anyone asks |
| Repeat rate over all customers | Only customers whose first order is at least 30 days old | Newer customers cannot have a 30-day answer yet, and would pull the rate down |

## Security

- The Eventstream endpoint uses Microsoft Entra (`EVENTSTREAM_AUTH=entra`). The shared key is the fallback, read from Key Vault.
- The storage account has shared keys switched off. The shortcut's identity can read one container.
- Names and e-mail addresses stop at Bronze. A test fails if one appears later.
- **Row-level security denies by default.** A viewer sees only the cities listed for them in `gold.city_access`, which starts empty and never goes into Git. This applies to viewers only: workspace admins, members and contributors see everything.
- For people who query the lakehouse directly, add a OneLake security role on `gold` only. The model's row-level security does not protect the files underneath. `DataAccessRoles` is off in `alm.settings.json`, so create the role in each stage.
