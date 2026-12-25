import json
from collections import Counter
from datetime import UTC, date, datetime, timedelta

import pyarrow.parquet as pq
import pytest

from generator.batch import ENTITIES, batch_truth, write_files
from generator.events import EVENT_TYPES, Faults, messages, order_events, stream_truth
from generator.simulation import (
    SilentStore,
    Spike,
    World,
    business_date,
    simulate_history,
    simulate_live,
)

START = datetime(2026, 10, 1, 12, tzinfo=UTC)
END = START + timedelta(minutes=12)


@pytest.fixture(scope="module")
def world():
    return World(customers=800)


@pytest.fixture(scope="module")
def calm(world):
    return simulate_live(world, START, END, 240)


def test_same_seed_gives_the_same_messages(world, calm):
    faults = Faults(0.02, 0.02, 0.02)
    again = simulate_live(World(customers=800), START, END, 240)
    assert messages(again, START, END, faults) == messages(calm, START, END, faults)


def test_another_seed_gives_other_events(calm):
    other = simulate_live(World(seed=8, customers=800), START, END, 240)
    assert [o.amount for o in other[:50]] != [o.amount for o in calm[:50]]


def test_all_eight_event_types_occur(world):
    orders = simulate_history(world, date(2026, 9, 1), 30)
    assert {e["event_type"] for o in orders for e in order_events(o)} == set(EVENT_TYPES)


def test_events_of_an_order_are_in_time_order(calm):
    for o in calm:
        times = [e["event_time"] for e in order_events(o)]
        assert times == sorted(times)


def test_no_faults_means_clean_messages(calm):
    sent = messages(calm, START, END, Faults())
    assert {m.fault for m in sent} == {""}
    ids = [json.loads(m.body)["event_id"] for m in sent]
    assert len(ids) == len(set(ids))


@pytest.mark.parametrize(
    ("switch", "fault"), [("duplicates", "duplicate"), ("late", "late"), ("missing_fields", "missing_field")]
)
def test_each_fault_has_its_own_switch(calm, switch, fault):
    sent = messages(calm, START, END, Faults(**{switch: 0.05}))
    counts = Counter(m.fault for m in sent)
    assert set(counts) == {"", fault}
    assert 0.03 < counts[fault] / len(sent) < 0.07


def test_duplicates_repeat_the_message_exactly(calm):
    sent = messages(calm, START, END, Faults(duplicates=0.05))
    bodies = Counter(m.body for m in sent)
    assert all(bodies[m.body] == 2 for m in sent if m.fault == "duplicate")


def test_late_messages_keep_their_business_time(calm):
    for m in messages(calm, START, END, Faults(late=0.05)):
        if m.fault == "late":
            happened = datetime.fromisoformat(json.loads(m.body)["event_time"])
            assert timedelta(minutes=2) <= m.send_at - happened <= timedelta(minutes=9)


def test_stream_truth_accounts_for_every_message(calm):
    truth = stream_truth(messages(calm, START, END, Faults(0.03, 0.03, 0.03)))
    assert truth["messages"] == truth["parsed"] + truth["rejected"]
    assert truth["parsed"] == truth["unique_events"] + truth["duplicates"]


def test_spike_changes_only_its_target(world, calm):
    spike = Spike("Bengaluru", "upi_fast", START + timedelta(minutes=5), START + timedelta(minutes=10))
    spiked = simulate_live(world, START, END, 240, spike=spike)
    changed = [(a, b) for a, b in zip(calm, spiked, strict=True) if a != b]
    assert changed
    assert all(b.store.city == "Bengaluru" and b.payments[0].provider == "upi_fast" for _, b in changed)

    def failure_rate(orders):
        hit = [p for o in orders for p in o.payments if spike.hits(o.store.city, p.provider, p.at)]
        return sum(not p.succeeded for p in hit) / len(hit)

    assert failure_rate(calm) < 0.10
    assert 0.45 < failure_rate(spiked) < 0.75


def test_silent_store_stops_and_others_do_not(world, calm):
    silent = SilentStore("S003", START + timedelta(minutes=5))
    orders = simulate_live(world, START, END, 240, silent=silent)
    gone = {o.order_id for o in calm} - {o.order_id for o in orders}
    assert gone
    assert all(o.store.store_id == "S003" and o.placed_at >= silent.start for o in calm if o.order_id in gone)
    assert not any(silent.hits(o.store.store_id, o.placed_at) for o in orders)


def test_history_contains_the_effect_the_report_should_find(world):
    world = World(customers=6000)
    first = date(2026, 7, 1)
    truth = batch_truth(simulate_history(world, first, 90), world, first + timedelta(days=89))
    assert truth["repeat_rate_30d_after_on_time"] - truth["repeat_rate_30d_after_late"] > 0.10


def test_a_rate_over_nothing_is_unknown_not_zero(world):
    """In under 30 days no customer can be judged. A 0 would claim that nobody came back."""
    first = date(2026, 9, 1)
    short = batch_truth(simulate_history(world, first, 10), world, first + timedelta(days=9))
    assert short["repeat_rate_30d"] is None and short["repeat_rate_30d_after_late"] is None
    assert short["average_order_value"] > 0
    empty = batch_truth([], world, first)
    assert (empty["net_revenue"], empty["average_order_value"], empty["late_delivery_share"]) == ("0", None, None)


def test_files_are_flat_dated_and_complete(world, tmp_path):
    first, days = date(2026, 9, 28), 6
    orders = simulate_history(world, first, days)
    write_files(orders, world, tmp_path, first, days)
    for entity, columns in ENTITIES.items():
        files = sorted((tmp_path / entity).iterdir())
        assert [f.name for f in files] == [f"{entity}_{first + timedelta(days=n)}.parquet" for n in range(days)]
        assert all(pq.read_schema(f).names == columns for f in files)
    placed = [r["order_id"] for f in (tmp_path / "orders").iterdir() for r in pq.read_table(f).to_pylist()]
    assert set(placed) == {str(o.order_id) for o in orders}


def test_a_refund_sends_the_order_again_on_the_refund_day(world, tmp_path):
    first, days = date(2026, 9, 1), 20
    orders = simulate_history(world, first, days)
    write_files(orders, world, tmp_path, first, days)
    last = first + timedelta(days=days - 1)
    moved = [o for o in orders if o.refunded_at and business_date(o.placed_at) < business_date(o.refunded_at) <= last]
    assert moved
    for o in moved[:10]:
        seen = {}
        for day in (business_date(o.placed_at), business_date(o.refunded_at)):
            rows = pq.read_table(tmp_path / "orders" / f"orders_{day}.parquet").to_pylist()
            seen[day] = next(r["status"] for r in rows if r["order_id"] == str(o.order_id))
        assert list(seen.values()) == ["delivered", "refunded"]


def test_faults_validation_rejects_invalid_shares():
    with pytest.raises(ValueError, match="finite numbers"):
        Faults(duplicates=-0.1)
    with pytest.raises(ValueError, match="finite numbers"):
        Faults(late=float("nan"))
    with pytest.raises(ValueError, match="sum to at most 1.0"):
        Faults(duplicates=0.5, late=0.4, missing_fields=0.2)


def test_provider_failure_rates_override_default_per_provider(world):
    rates = {"upi_fast": 0.01, "netpay": 0.25}
    orders = simulate_live(world, START, END, 240, provider_failure_rates=rates)
    by_provider: dict[str, list[bool]] = {}
    for o in orders:
        for p in o.payments:
            by_provider.setdefault(p.provider, []).append(not p.succeeded)
    assert sum(by_provider["upi_fast"]) / len(by_provider["upi_fast"]) < 0.05
    assert sum(by_provider["netpay"]) / len(by_provider["netpay"]) > 0.15


def test_sinks_oauth_scope_and_config_validation(monkeypatch, tmp_path):
    from generator import sinks

    assert sinks._oauth_scope("ns.servicebus.windows.net:9093") == "https://ns.servicebus.windows.net/.default"
    assert (
        sinks._oauth_scope(" https://a.servicebus.windows.net:9093 , b.servicebus.windows.net:9093 ")
        == "https://a.servicebus.windows.net/.default"
    )
    with pytest.raises(ValueError, match="no valid host"):
        sinks._oauth_scope(" :9093")

    monkeypatch.setenv("EVENTSTREAM_AUTH", "bogus")
    with pytest.raises(ValueError, match="EVENTSTREAM_AUTH must be none, sas or entra"):
        sinks.kafka_config()

    # Local callers pass auth="none" so EVENTSTREAM_AUTH cannot leak into local Docker Kafka.
    assert "security.protocol" not in sinks.kafka_config(auth="none")

    monkeypatch.delenv("EVENTSTREAM_CONNECTION_STRING", raising=False)
    monkeypatch.delenv("KEY_VAULT_URL", raising=False)
    with pytest.raises(ValueError, match="KEY_VAULT_URL"):
        sinks.kafka_config(auth="sas")

    with pytest.raises(ValueError, match="No parquet files"):
        sinks.upload(tmp_path, "acct", "landing")


def test_sinks_key_vault_empty_secret_raises_runtime_error(monkeypatch):
    import sys
    import types

    from generator import sinks

    monkeypatch.delenv("EVENTSTREAM_CONNECTION_STRING", raising=False)
    monkeypatch.setenv("KEY_VAULT_URL", "https://example.vault.azure.net")

    fake_identity = types.SimpleNamespace(DefaultAzureCredential=lambda: object())

    class FakeSecretClient:
        def __init__(self, vault, cred):
            self.vault = vault

        def get_secret(self, name):
            return types.SimpleNamespace(value=None)

    fake_kv = types.SimpleNamespace(SecretClient=FakeSecretClient)
    monkeypatch.setitem(sys.modules, "azure.identity", fake_identity)
    monkeypatch.setitem(sys.modules, "azure.keyvault.secrets", fake_kv)
    with pytest.raises(RuntimeError, match="has no value"):
        sinks.kafka_config(auth="sas")


def test_cli_validation_and_empty_history(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from generator import cli, sinks

    empty_out = tmp_path / "empty_history"
    args = SimpleNamespace(
        seed=7,
        customers=0,
        duplicates=0.0,
        late=0.0,
        missing_fields=0.0,
        days=2,
        first_day=date(2026, 9, 1),
        defects=0.0,
        out=str(empty_out),
    )
    cli.history(args)
    assert (empty_out / "events.jsonl").read_bytes() == b""

    live_base = dict(
        seed=7,
        customers=50,
        duplicates=0.0,
        late=0.0,
        missing_fields=0.0,
        minutes=5,
        rate=10,
        fault_after=1,
        spike=None,
        spike_minutes=2,
        silent_store=None,
        topic="t",
    )
    with pytest.raises(ValueError, match="--minutes"):
        cli.live(SimpleNamespace(**(live_base | {"minutes": 0})))
    with pytest.raises(ValueError, match="--rate"):
        cli.live(SimpleNamespace(**(live_base | {"rate": -1})))
    with pytest.raises(ValueError, match="--minutes"):
        cli.live(SimpleNamespace(**(live_base | {"minutes": float("nan")})))
    with pytest.raises(ValueError, match="--customers"):
        cli.live(SimpleNamespace(**(live_base | {"customers": 0})))
    with pytest.raises(ValueError, match="--defects"):
        cli.history(SimpleNamespace(**(vars(args) | {"defects": 1.5, "out": str(tmp_path / "unused")})))
    monkeypatch.setattr("sys.argv", ["opsgen", "replay", "--file", str(tmp_path / "missing.jsonl")])
    with pytest.raises(SystemExit, match="opsgen: .*missing.jsonl"):
        cli.main()
    with pytest.raises(ValueError, match="--fault-after"):
        cli.live(SimpleNamespace(**(live_base | {"spike": "Bengaluru/upi_fast", "fault_after": 5})))
    with pytest.raises(ValueError, match="--silent-store"):
        cli.live(SimpleNamespace(**(live_base | {"silent_store": "S999"})))

    bad_jsonl = tmp_path / "bad.jsonl"
    bad_jsonl.write_bytes(b"\n{not json}\n")
    with pytest.raises(ValueError, match="invalid JSON"):
        cli.replay(SimpleNamespace(file=str(bad_jsonl), topic="t"))

    sent_batches = []
    monkeypatch.setattr(sinks, "send", lambda batch, topic, realtime=False: sent_batches.append(batch) or {})
    good_jsonl = tmp_path / "good.jsonl"
    good_jsonl.write_bytes(b'\n{"order_id": 123}\n{"event_id": "x"}\n')
    cli.replay(SimpleNamespace(file=str(good_jsonl), topic="t"))
    assert [(m.key, m.body) for m in sent_batches[0]] == [
        ("123", b'{"order_id": 123}'),
        ("", b'{"event_id": "x"}'),
    ]


def test_activator_query_render_null_safety_and_vanished_key_expiry():
    from local.activator import Activator, Rule, _render_query

    ts = datetime(2026, 10, 1, 12, tzinfo=UTC)
    assert (
        _render_query("PaymentFailureStatus() | where x == now()", ts)
        == "PaymentFailureStatus(datetime(2026-10-01T12:00:00+00:00)) | where x == now()"
    )

    class FakeKusto:
        def __init__(self, responses):
            self.responses = iter(responses)

        def query(self, text):
            return next(self.responses)

    act = Activator(
        FakeKusto(
            [
                [{"key": "a", "attempts": 40, "is_breach": 1}, {"key": "b", "attempts": 10, "is_breach": None}],
                [{"key": "a", "attempts": 40, "is_breach": 1}],
                [{"key": "b", "attempts": 10, "is_breach": 0}],  # "a" vanished -> cleared
                [{"key": "a", "attempts": 40, "is_breach": 1}],  # "a" returns breaching -> re-alerts!
            ]
        )
    )
    act.rules = [Rule("Pay", "PaymentFailureStatus()", "key", "is_breach", 0.5)]
    assert act.evaluate() == [("Pay", "a")]
    assert act.evaluate() == []
    assert act.evaluate() == []
    assert act.evaluate() == [("Pay", "a")]


def test_kusto_client_retries_transient_503():
    import httpx

    from local.kusto import Kusto

    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls < 2:
            return httpx.Response(503, text="busy")
        return httpx.Response(200, json={"Tables": [{"Columns": [{"ColumnName": "ok"}], "Rows": [[1]]}]})

    with Kusto("http://kusto.test", "ops", retries=3) as client:
        client._http = httpx.Client(base_url="http://kusto.test", transport=httpx.MockTransport(handler))
        assert client.query("print ok = 1") == [{"ok": 1}]
    assert calls == 2


@pytest.mark.parametrize(
    ("body", "reason"),
    [
        ({"json": {"error": {"message": "Request is invalid", "@message": "SEM0100: no column 'x'"}}}, "SEM0100"),
        ({"text": "gateway says no"}, "gateway says no"),
        ({"json": ["unexpected"]}, "unexpected"),
    ],
)
def test_kusto_errors_name_the_reason(body, reason):
    import httpx

    from local.kusto import Kusto, KustoError

    with Kusto("http://kusto.test", "ops") as client:
        transport = httpx.MockTransport(lambda _: httpx.Response(400, **body))
        client._http = httpx.Client(base_url="http://kusto.test", transport=transport)
        with pytest.raises(KustoError, match=reason):
            client.query("T | where x")
