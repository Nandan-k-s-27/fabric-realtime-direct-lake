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
