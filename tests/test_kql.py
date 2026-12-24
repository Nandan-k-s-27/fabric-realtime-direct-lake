"""Runs the KQL in kql/ on the Kusto emulator and compares it with the generator's own totals."""

import json
import re
from datetime import UTC, datetime, timedelta

import pytest

from generator.events import Faults, messages, stream_truth
from generator.simulation import SilentStore, Spike, World, simulate_live
from local.activator import Activator
from local.kusto import KQL
from local.lakehouse import FABRIC

pytestmark = pytest.mark.kusto

START = datetime(2026, 10, 1, 12, tzinfo=UTC)
MINUTE = timedelta(minutes=1)
FAULTS = Faults(duplicates=0.02, late=0.02, missing_fields=0.01)


@pytest.fixture(scope="module")
def world():
    return World(customers=800)


# Tests that share the `calm` database stay on one worker when the suite runs with -n.
on_calm = pytest.mark.xdist_group("calm")


def replay(kusto, world, minutes, **faults):
    """Delivers messages minute by minute and evaluates the alert rules after each one."""
    end = START + minutes * MINUTE
    sent = messages(simulate_live(world, START, end, 240, **faults), START, end, FAULTS)
    activator, alerts = Activator(kusto), []
    # Pipeline health compares arrival times with now, so a replayed day means nothing to it.
    activator.rules = [r for r in activator.rules if r.name != "Pipeline health"]
    for n in range(1, minutes + 1):
        until = START + n * MINUTE
        kusto.ingest(m.body for m in sent if until - MINUTE <= m.send_at < until)
        alerts += [(until, *alert) for alert in activator.evaluate(until)]
    kusto.ingest(m.body for m in sent if m.send_at >= end)
    return stream_truth(sent), alerts


@pytest.fixture(scope="module")
def calm(new_database, world):
    kusto = new_database("calm")
    truth, alerts = replay(kusto, world, 10)
    return kusto, truth, alerts


@on_calm
def test_every_raw_message_is_parsed_or_rejected(calm):
    kusto, truth, _ = calm
    row = kusto.query("RawIsAccountedFor()")[0]
    assert row["balanced"]
    assert (row["raw"], row["parsed"], row["rejected"]) == (truth["messages"], truth["parsed"], truth["rejected"])


@on_calm
def test_views_count_each_event_once(calm):
    kusto, truth, _ = calm
    assert truth["duplicates"] > 0
    assert kusto.query("AppEventsUnique | count")[0]["Count"] == truth["unique_events"]
    assert kusto.query("DuplicateEvents()") == []
    totals = kusto.query("PaymentsPerMinute | summarize attempts = sum(attempts), failures = sum(failures)")[0]
    assert (totals["attempts"], totals["failures"]) == (truth["payment_attempts"], truth["payment_failures"])


@on_calm
def test_normal_trade_raises_no_alert(calm):
    assert calm[2] == []


def test_spike_raises_exactly_one_alert_within_five_minutes(new_database, world):
    spike = Spike("Bengaluru", "upi_fast", START + 5 * MINUTE, START + 10 * MINUTE)
    _, alerts = replay(new_database("spike"), world, 16, spike=spike)
    assert [(rule, key) for _, rule, key in alerts] == [("Payment failures", "Bengaluru / upi_fast")]
    assert MINUTE <= alerts[0][0] - spike.start <= 5 * MINUTE


def test_silent_store_raises_exactly_one_alert(new_database, world):
    silent = SilentStore("S003", START + 20 * MINUTE)
    kusto = new_database("silent")
    end = START + 45 * MINUTE
    # A busier day, so that every store clears the minimum of 7 expected orders in 15 minutes.
    sent = messages(simulate_live(world, START, end, 400, silent=silent), START, end, Faults())
    orders = [m for m in sent if b'"order_placed"' in m.body]
    activator, alerts = Activator(kusto), []
    activator.rules = [r for r in activator.rules if r.name == "Silent store"]
    for n in range(5, 46, 5):
        until = START + n * MINUTE
        kusto.ingest(m.body for m in orders if until - 5 * MINUTE <= m.send_at < until)
        alerts += [(until, key) for _, key in activator.evaluate(until)]
    assert [key for _, key in alerts] == ["S003"]
    assert 15 * MINUTE <= alerts[0][0] - silent.start <= 20 * MINUTE


def test_bad_values_never_block_ingestion(new_database):
    """The update policy is transactional: an error while parsing would stop every message, not one."""
    kusto = new_database("bad_values")
    good = {"event_id": "a", "event_time": "2026-10-01T12:00:00Z", "event_type": "order_placed", "amount": 5.5}
    cases = [
        good,
        good | {"event_id": "b", "amount": "not a number"},
        good | {"event_id": "c", "event_time": "yesterday"},
        good | {"event_id": None},
        good | {"event_id": ""},
        good | {"event_id": {"nested": 1}},
        {"unrelated": True},
        {},
    ]
    kusto.ingest(json.dumps(c).encode() for c in cases)
    row = kusto.query("RawIsAccountedFor()")[0]
    assert row["balanced"] and row["raw"] == len(cases)
    reasons = kusto.query("AppEventsRejected | summarize n = count() by reason")
    assert {r["reason"]: r["n"] for r in reasons} == {
        "missing event_time": 1,
        "missing event_id": 2,
        "missing event_id and event_time": 2,
    }
    assert kusto.query("AppEvents | where event_id == 'b' | project no_amount = isnull(amount)") == [
        {"no_amount": True}
    ]


def test_pipeline_health_sees_old_data_and_rejects(new_database):
    kusto = new_database("health")

    def breaches():
        return {r["signal"] for r in kusto.query("PipelineHealth()") if r["is_breach"]}

    assert breaches() == {"minutes since newest event"}
    now = datetime.now(UTC).isoformat()
    fresh = [json.dumps({"event_id": str(n), "event_time": now}).encode() for n in range(50)]
    kusto.ingest(fresh)
    assert breaches() == set()
    kusto.ingest([b'{"event_id": "x"}'])
    assert breaches() == {"rejected share, 10 minutes"}


@on_calm
def test_dashboard_queries_run(calm):
    kusto = calm[0]
    path = FABRIC / "rtd_operations.KQLDashboard" / "RealTimeDashboard.json"
    dashboard = json.loads(path.read_text(encoding="utf-8"))
    columns = {}
    for q in dashboard["queries"]:
        window = f"let _startTime = datetime({START.isoformat()});\nlet _endTime = _startTime + 10m;\n"
        rows = kusto.query(window + q["text"])
        columns[q["id"]] = set(rows[0]) if rows else set()
    for tile in dashboard["tiles"]:
        shown = columns[tile["queryRef"]["queryId"]]
        options = tile["visualOptions"]
        for name in [options.get("xColumn"), *options.get("yColumns", []), *options.get("seriesColumns", [])]:
            assert not name or name in shown, f"{tile['title']}: no column {name}"


@on_calm
def test_live_model_tables_match_the_functions(calm):
    kusto = calm[0]
    for path in (FABRIC / "sm_operations.SemanticModel" / "definition" / "tables").glob("Live *.tmdl"):
        text = path.read_text(encoding="utf-8")
        query = re.search(r'EventhouseUri, "eh_ops", "(.+?)"', text)[1]
        actual = {r["ColumnName"] for r in kusto.query(f"{query} | getschema")}
        wanted = set(re.findall(r"sourceColumn: (\w+)", text))
        assert wanted and wanted <= actual, path.name


@on_calm
def test_eventhouse_item_creates_the_same_schema(calm, new_database):
    item = FABRIC / "eh_ops.Eventhouse/.children/eh_ops.KQLDatabase/DatabaseSchema.kql"
    text = item.read_text(encoding="utf-8")
    onelake = (KQL / "06_onelake.kql").read_text(encoding="utf-8")
    command = next(line for line in onelake.splitlines() if line.startswith("."))
    assert command in text
    exported = new_database("exported", text.replace(command, ""))

    def schema(kusto):
        rows = kusto.command(f".show database {kusto.database} schema as csl script")
        return sorted(next(iter(r.values())).replace(kusto.database, "db") for r in rows)

    assert schema(exported) == schema(calm[0])
