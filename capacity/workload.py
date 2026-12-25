"""The fixed workload: 30 minutes of events, one Gold refresh and 20 report queries, always the same."""

import statistics
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

import httpx

from deploy.fabric import Fabric
from generator import sinks
from generator.cli import TOPIC
from generator.events import Faults, messages
from generator.simulation import World, simulate_live
from local.kusto import Kusto

MINUTES, ORDERS_PER_MINUTE, SEED = 30, 240, 7
DAX_URL = "https://api.powerbi.com/v1.0/myorg/groups/{}/datasets/{}/executeQueries"
DAX_SCOPE = "https://analysis.windows.net/powerbi/api/.default"
KUSTO_SCOPE = "https://api.kusto.windows.net/.default"

# What the pages Month and Store detail ask. Each runs four times: the first is the cold one.
QUERIES = {
    "month cards": """EVALUATE ROW("a", [Net Revenue], "b", [Average Order Value], "c", [Late Delivery %])""",
    "revenue by month and city": """EVALUATE SUMMARIZECOLUMNS('Date'[Month], Store[City], "v", [Net Revenue])""",
    "repeat rate by delivery": """EVALUATE SUMMARIZECOLUMNS(Orders[Delivery Result], "v", [Repeat Rate 30d])""",
    "store table": """EVALUATE SUMMARIZECOLUMNS(Store[Store Name], Store[City], "a", [Net Revenue],
        "b", [Average Delivery Minutes], "c", [Payment Failure %])""",
    "sales by category": """EVALUATE SUMMARIZECOLUMNS(Product[Category], "v", [Item Sales])""",
}
ROUNDS = 4


def percentiles(values: list[float]) -> dict:
    cuts = statistics.quantiles(values, n=100, method="inclusive")
    return {"p50": round(cuts[49], 2), "p95": round(cuts[94], 2)}


def report_queries(ask: Callable[[str], None], clock=time.perf_counter) -> dict:
    """`cold` is the first run of each query after the refresh, `warm` the later ones."""
    cold, warm = [], []
    for n in range(ROUNDS):
        for query in QUERIES.values():
            start = clock()
            ask(query)
            (warm if n else cold).append(clock() - start)
    return {"queries": len(cold) + len(warm), "cold_seconds": percentiles(cold), "warm_seconds": percentiles(warm)}


def report_client(fabric: Fabric, workspace: str, token: Callable[[], str]) -> Callable[[str], None]:
    """Asks the model over REST, as yourself: a service principal may not, because the model has roles."""
    http = httpx.Client(timeout=120)
    model = fabric.item(workspace, "SemanticModel", "sm_operations")

    def ask(query: str) -> None:
        headers = {"Authorization": f"Bearer {token()}"}
        answer = http.post(DAX_URL.format(workspace, model), json={"queries": [{"query": query}]}, headers=headers)
        answer.raise_for_status()

    ask.close = http.close  # type: ignore[attr-defined]
    return ask


def _event_delays(rows: list[dict]) -> tuple[int, dict[str, float | None]]:
    if not rows or not rows[0].get("events"):
        return 0, {"p50": None, "p95": None}
    row = rows[0]
    delays = {k: round(row[k], 2) if row.get(k) is not None else None for k in ("p50", "p95")}
    return int(row["events"]), delays


def run(fabric: Fabric, workspace_name: str, token_for: Callable[[str], Callable[[], str]], minutes=MINUTES) -> dict:
    workspace = fabric.workspace(workspace_name)
    database = fabric.item(workspace, "KQLDatabase", "eh_ops")
    details = fabric.call("GET", f"workspaces/{workspace}/kqlDatabases/{database}").json()
    kusto = Kusto(details["properties"]["queryServiceUri"], "eh_ops", token_for(KUSTO_SCOPE))
    ask = report_client(fabric, workspace, token_for(DAX_SCOPE))
    try:
        # No faults: a late event would look like a slow pipeline.
        start = datetime.now(UTC)
        end = start + timedelta(minutes=minutes)
        orders = simulate_live(World(SEED), start, end, ORDERS_PER_MINUTE)
        sent = sinks.send(messages(orders, start, end, Faults(), SEED), TOPIC)

        refresh_start = time.perf_counter()
        fabric.refresh_lake_views(workspace)
        refresh = time.perf_counter() - refresh_start

        reports = report_queries(ask)
        window = f"event_time between (datetime({start.isoformat()}) .. datetime({end.isoformat()}))"
        rows = kusto.query(f"""
            AppEvents | where {window}
            | extend s = (ingested_at - event_time) / 1s
            | summarize events = count(), p50 = percentile(s, 50), p95 = percentile(s, 95)""")
        arrived, event_to_table = _event_delays(rows)
        return {
            "started_at": start.isoformat(timespec="seconds"),
            "minutes_of_events": minutes,
            "events_sent": sent["acknowledged"],
            "events_arrived": arrived,
            "event_to_table_seconds": event_to_table,
            "gold_refresh_seconds": round(refresh, 1),
            "report": reports,
        }
    finally:
        close = getattr(ask, "close", None)
        if close:
            close()
