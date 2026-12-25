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

START = datetime(2026, 10, 1, 12, tzinfo=UTC)
MINUTE = timedelta(minutes=1)
HOUR = timedelta(hours=1)
FAULTS = Faults(duplicates=0.02, late=0.02, missing_fields=0.01)


def _ingest_payment_bucket(kusto, at: datetime, city: str, provider: str, attempts: int, failures: int, tag: str):
    """Writes synthetic payment attempts at `at` directly to AppEventsRaw."""
    rows = []
    stamp = at.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    for n in range(attempts):
        rows.append(
            json.dumps(
                {
                    "event_id": f"{tag}-{city}-{provider}-{n}",
                    "event_type": "payment_failed" if n < failures else "payment_succeeded",
                    "event_time": stamp,
                    "order_id": f"ord-{tag}-{n}",
                    "store_id": "S001",
                    "city": city,
                    "provider": provider,
                    "amount": 100.0,
                }
            ).encode()
        )
    kusto.ingest(rows)


def test_database_schema_matches_kql_folder():
    """Offline guard so edits to kql/*.kql cannot silently drift from DatabaseSchema.kql."""
    item = FABRIC / "eh_ops.Eventhouse/.children/eh_ops.KQLDatabase/DatabaseSchema.kql"
    actual_lines = [
        line
        for line in item.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.startswith("// First version")
    ]
    expected_lines = [
        line
        for path in sorted(KQL.glob("*.kql"))
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    assert actual_lines == expected_lines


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
def calm(shared_database, world):
    kusto = shared_database("calm")
    truth, alerts = replay(kusto, world, 10)
    return kusto, truth, alerts


@on_calm
@pytest.mark.kusto
def test_every_raw_message_is_parsed_or_rejected(calm):
    kusto, truth, _ = calm
    row = kusto.query("RawIsAccountedFor()")[0]
    assert row["balanced"]
    assert (row["raw"], row["parsed"], row["rejected"]) == (truth["messages"], truth["parsed"], truth["rejected"])


@on_calm
@pytest.mark.kusto
def test_views_count_each_event_once(calm):
    kusto, truth, _ = calm
    assert truth["duplicates"] > 0
    assert kusto.query("AppEventsUnique | count")[0]["Count"] == truth["unique_events"]
    assert kusto.query("DuplicateEvents()") == []
    totals = kusto.query("PaymentsPerMinute | summarize attempts = sum(attempts), failures = sum(failures)")[0]
    assert (totals["attempts"], totals["failures"]) == (truth["payment_attempts"], truth["payment_failures"])


@on_calm
@pytest.mark.kusto
def test_normal_trade_raises_no_alert(calm):
    assert calm[2] == []


@pytest.mark.kusto
def test_spike_raises_exactly_one_alert_within_five_minutes(new_database, world):
    spike = Spike("Bengaluru", "upi_fast", START + 5 * MINUTE, START + 10 * MINUTE)
    _, alerts = replay(new_database("spike"), world, 16, spike=spike)
    assert [(rule, key) for _, rule, key in alerts] == [("Payment failures", "Bengaluru / upi_fast")]
    assert MINUTE <= alerts[0][0] - spike.start <= 5 * MINUTE


@pytest.mark.kusto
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


@pytest.mark.kusto
def test_bad_values_never_block_ingestion(new_database):
    """The update policy is transactional: an error while parsing would stop every message, not one."""
    kusto = new_database("bad_values")
    good = {"event_id": "a", "event_time": "2026-10-01T12:00:00Z", "event_type": "order_placed", "amount": 5.5}
    cases = [
        good,
        good | {"event_id": "b", "amount": "not a number"},
        good | {"event_id": "0b8f6a52-3c1e-5d7a-9e44-7f2f1a6c9d10"},
        good | {"event_id": 7},
        good | {"event_id": [1]},
        good | {"event_id": "c", "event_time": "yesterday"},
        good | {"event_id": None},
        good | {"event_id": ""},
        good | {"event_id": {"nested": 1}},
        {"unrelated": True},
        {},
        good | {"event_id": "d", "event_time": "9999-12-31T00:00:00Z"},
        good | {"event_id": "e", "event_time": "1970-01-01T00:00:00Z"},
    ]
    kusto.ingest(json.dumps(c).encode() for c in cases)
    row = kusto.query("RawIsAccountedFor()")[0]
    assert row["balanced"] and row["raw"] == len(cases)
    reasons = kusto.query("AppEventsRejected | summarize n = count() by reason")
    assert {r["reason"]: r["n"] for r in reasons} == {
        "missing event_time": 1,
        "missing event_id": 4,
        "missing event_id and event_time": 2,
        "implausible event_time": 2,
    }
    accepted = {r["event_id"] for r in kusto.query("AppEvents | project event_id")}
    assert accepted == {"a", "b", "0b8f6a52-3c1e-5d7a-9e44-7f2f1a6c9d10", "7"}
    assert kusto.query("AppEvents | where event_id == 'b' | project no_amount = isnull(amount)") == [
        {"no_amount": True}
    ]


@pytest.mark.kusto
def test_pipeline_health_sees_old_data_and_rejects(new_database):
    kusto = new_database("health")

    def breaches():
        return {r["signal"] for r in kusto.query("PipelineHealth()") if r["is_breach"]}

    assert breaches() == {"minutes since newest event"}  # no event at all must not read as 0 minutes
    now = datetime.now(UTC).isoformat()
    fresh = [json.dumps({"event_id": str(n), "event_time": now}).encode() for n in range(50)]
    kusto.ingest(fresh)
    assert breaches() == set()
    kusto.ingest([b'{"event_id": "x"}'])
    assert breaches() == {"rejected share, 10 minutes"}
    # Two days into an outage the newest event has left the window that is searched. That is still a breach.
    later = (datetime.now(UTC) + timedelta(days=2)).isoformat()
    row = next(r for r in kusto.query(f"PipelineHealth(datetime({later}))") if r["signal"].startswith("minutes"))
    assert (row["value"], row["is_breach"]) == (1440.0, 1)


@pytest.mark.kusto
def test_a_silent_store_stays_in_breach_until_it_sells_again(new_database):
    kusto = new_database("silent_long")

    def sell(store, first, last):
        event = {"event_type": "order_placed", "store_id": store, "city": "Pune"}
        times = [START + n * MINUTE for n in range(first, last)]
        kusto.ingest(
            json.dumps(event | {"event_id": f"{store}-{t}", "event_time": t.isoformat()}).encode() for t in times
        )

    def silent(minute):
        return [r["store_id"] for r in kusto.query(f"SilentStores(datetime({(START + minute * MINUTE).isoformat()}))")]

    sell("S001", 0, 60)
    sell("S002", 0, 400)
    assert silent(70) == []
    assert [silent(m) for m in (76, 100, 130, 240)] == [["S001"]] * 4
    assert silent(60 + 4 * 60 + 5) == []  # after four hours it counts as closed
    sell("S001", 240, 245)
    assert silent(245) == []


@pytest.mark.kusto
def test_an_outage_of_the_feed_does_not_make_every_store_silent(new_database):
    kusto = new_database("outage")

    def sell(store, first, last):
        event = {"event_type": "order_placed", "store_id": store, "city": "Pune"}
        times = [START + n * MINUTE for n in range(first, last)]
        kusto.ingest(
            json.dumps(event | {"event_id": f"{store}-{t}", "event_time": t.isoformat()}).encode() for t in times
        )

    def silent(minute):
        return [r["store_id"] for r in kusto.query(f"SilentStores(datetime({(START + minute * MINUTE).isoformat()}))")]

    sell("S001", 0, 60)
    sell("S002", 0, 60)
    sell("S002", 180, 220)  # two hours later only one store is back
    assert silent(181) == [] and silent(190) == []
    assert silent(200) == ["S001"]  # the feed has been up for longer than the allowed silence


@on_calm
@pytest.mark.kusto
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
@pytest.mark.kusto
def test_live_model_tables_match_the_functions(calm):
    kusto = calm[0]
    for path in (FABRIC / "sm_operations.SemanticModel" / "definition" / "tables").glob("Live *.tmdl"):
        text = path.read_text(encoding="utf-8")
        query = re.search(r'EventhouseUri, "eh_ops", "(.+?)"', text)[1]
        actual = {r["ColumnName"] for r in kusto.query(f"{query} | getschema")}
        wanted = set(re.findall(r"sourceColumn: (\w+)", text))
        assert wanted and wanted <= actual, path.name


@on_calm
@pytest.mark.kusto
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


@pytest.mark.kusto
def test_baseline_falls_back_on_cold_start(new_database):
    kusto = new_database("baseline_cold")
    for h in range(3):
        _ingest_payment_bucket(kusto, START - (h + 2) * HOUR, "Bengaluru", "upi_fast", 50, 1, f"cold-{h}")
    _ingest_payment_bucket(kusto, START - MINUTE, "Bengaluru", "upi_fast", 50, 2, "now")
    row = kusto.query(f"PaymentFailureStatus(datetime({START.isoformat()}))")[0]
    assert row["baseline_source"] == "fallback"
    assert row["baseline_rate"] is None
    assert (row["max_rate"], row["floor_rate"]) == (0.10, 0.06)


@pytest.mark.kusto
def test_baseline_learns_distinct_rates_per_provider(new_database):
    kusto = new_database("baseline_distinct")
    for h in range(8):
        at = START - (h + 2) * HOUR
        _ingest_payment_bucket(kusto, at, "Bengaluru", "upi_fast", 200, 3, f"upi-{h}")  # 1.5%
        _ingest_payment_bucket(kusto, at, "Bengaluru", "netpay", 200, 16, f"net-{h}")  # 8.0%
    _ingest_payment_bucket(kusto, START - MINUTE, "Bengaluru", "upi_fast", 200, 24, "now-upi")  # 12% spike
    _ingest_payment_bucket(kusto, START - MINUTE, "Bengaluru", "netpay", 200, 16, "now-net")  # 8% normal
    rows = {r["provider"]: r for r in kusto.query(f"PaymentFailureStatus(datetime({START.isoformat()}))")}
    assert rows["upi_fast"]["baseline_source"] == "provider"
    assert rows["netpay"]["baseline_source"] == "provider"
    assert abs(rows["upi_fast"]["baseline_rate"] - 0.015) < 0.005
    assert abs(rows["netpay"]["baseline_rate"] - 0.08) < 0.005
    assert rows["upi_fast"]["is_breach"] == 1
    assert rows["netpay"]["is_breach"] == 0


@pytest.mark.kusto
def test_baseline_ignores_active_spike_in_guard_window(new_database):
    kusto = new_database("baseline_guard")
    for h in range(8):
        _ingest_payment_bucket(kusto, START - (h + 2) * HOUR, "Bengaluru", "upi_fast", 100, 2, f"ok-{h}")
    # 45 minutes of ongoing outage inside the 1h guard window must not pollute the baseline.
    for m in range(5, 50, 5):
        _ingest_payment_bucket(kusto, START - m * MINUTE, "Bengaluru", "upi_fast", 50, 30, f"spike-{m}")
    _ingest_payment_bucket(kusto, START - MINUTE, "Bengaluru", "upi_fast", 50, 30, "now")
    row = kusto.query(f"PaymentFailureStatus(datetime({START.isoformat()}))")[0]
    assert row["baseline_source"] == "provider"
    assert row["baseline_rate"] < 0.04
    assert row["is_breach"] == 1


@pytest.mark.kusto
def test_baseline_resists_historical_outage_via_median(new_database):
    kusto = new_database("baseline_median")
    for h in range(10):
        _ingest_payment_bucket(kusto, START - (h + 2) * HOUR, "Bengaluru", "upi_fast", 100, 2, f"ok-{h}")
    for h in range(2):
        _ingest_payment_bucket(kusto, START - (h + 12) * HOUR, "Bengaluru", "upi_fast", 100, 70, f"hist-spike-{h}")
    _ingest_payment_bucket(kusto, START - MINUTE, "Bengaluru", "upi_fast", 100, 2, "now")
    row = kusto.query(f"PaymentFailureStatus(datetime({START.isoformat()}))")[0]
    assert row["baseline_source"] == "provider"
    assert abs(row["baseline_rate"] - 0.02) < 0.005


@pytest.mark.kusto
def test_baseline_respects_cap(new_database):
    kusto = new_database("baseline_cap")
    for h in range(8):
        _ingest_payment_bucket(kusto, START - (h + 2) * HOUR, "Bengaluru", "netpay", 100, 40, f"bad-{h}")
    _ingest_payment_bucket(kusto, START - MINUTE, "Bengaluru", "netpay", 100, 40, "now")
    row = kusto.query(f"PaymentFailureStatus(datetime({START.isoformat()}))")[0]
    assert row["baseline_source"] == "provider"
    assert row["baseline_rate"] == 0.15
