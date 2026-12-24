"""Runs the Fabric notebooks on local Spark and compares Gold with the generator's own totals."""

import json
from datetime import date, timedelta

import pytest
from conftest import unavailable

from generator.batch import batch_truth, write_files
from generator.events import Faults, messages, stream_truth
from generator.simulation import World, business_date, simulate_history
from local.lakehouse import FABRIC, build, local_spark
from local.tmdl import read_tables

pytestmark = [pytest.mark.spark, pytest.mark.xdist_group("spark")]

FIRST, DAYS, DEFECTS = date(2026, 9, 1), 60, 0.005
LAST = FIRST + timedelta(days=DAYS - 1)


@pytest.fixture(scope="module")
def built(tmp_path_factory):
    try:
        spark = local_spark()
    except Exception as error:  # no pyspark, or no usable Java
        unavailable(f"Spark does not start: {error}")
    data = tmp_path_factory.mktemp("history")
    world = World(customers=2500)
    orders = simulate_history(world, FIRST, DAYS)
    write_files(orders, world, data / "landing", FIRST, DAYS, DEFECTS)
    kept = [o for o in orders if business_date(o.placed_at) <= LAST]
    start, end = min(o.placed_at for o in kept), max(o.placed_at for o in kept) + timedelta(hours=1)
    sent = messages(orders, start, end, Faults(0.02, 0.02, 0.01))
    (data / "events.jsonl").write_bytes(b"\n".join(m.body for m in sent) + b"\n")
    truth = batch_truth(orders, world, LAST, DEFECTS) | stream_truth(sent)
    yield build(spark, data), truth
    spark.stop()


def run_checks(lake, truth):
    lake.run("nb_checks", expected=json.dumps(truth), check_freshness=False)


def test_every_check_and_every_total_matches_the_generator(built, capsys):
    run_checks(*built)
    printed = capsys.readouterr().out
    assert "18 of 18 checks pass" in printed
    assert "14 of 14 totals match the generator" in printed


def test_bad_rows_are_kept_with_the_reason(built):
    lake, truth = built
    rows = lake.sql("SELECT failed_rules, COUNT(*) AS n FROM quarantine.orders GROUP BY failed_rules").collect()
    reasons = {r["failed_rules"]: r["n"] for r in rows}
    assert set(reasons) == {"has_customer", "valid_amount"}
    assert sum(reasons.values()) == truth["orders_quarantined"]
    # Each constraint sees only the rows the previous one kept, so the drops add up to the quarantine.
    assert sum(n for name, n in lake.dropped.items() if name.startswith("silver.orders.")) == sum(reasons.values())


def test_the_checks_catch_a_wrong_total(built):
    lake, truth = built
    with pytest.raises(AssertionError, match="orders_completed"):
        run_checks(lake, truth | {"orders_completed": truth["orders_completed"] + 1})


@pytest.mark.parametrize(
    ("view", "damage", "check"),
    [
        ("gold.fact_orders", "SELECT * FROM {0} UNION ALL (SELECT * FROM {0} LIMIT 1)", "fact_orders key"),
        ("gold.dim_store", "SELECT * FROM {0} WHERE store_key <> 1", "orders to store"),
        ("quarantine.orders", "SELECT * FROM {0} LIMIT 0", "every order is in Silver or quarantine"),
    ],
)
def test_the_checks_catch_damage(built, view, damage, check):
    """As on a normal day: without the generator's totals to compare with."""
    lake, _ = built
    good = lake.sql(f"SELECT * FROM {view}")
    try:
        lake.view(view, lake.sql(damage.format(view)))
        with pytest.raises(AssertionError, match=check):
            lake.run("nb_checks", check_freshness=False)
    finally:
        lake.view(view, good)


def test_model_columns_exist_in_gold_with_a_matching_type(built):
    lake, _ = built
    fits = {
        "int64": ("bigint", "int"),
        "string": ("string",),
        "double": ("double",),
        "boolean": ("boolean",),
        "decimal": ("decimal",),
        "dateTime": ("timestamp", "date"),
    }
    checked = 0
    for table in read_tables(FABRIC / "sm_operations.SemanticModel" / "definition").values():
        if not table.entity:
            continue
        actual = dict(lake.sql(f"SELECT * FROM gold.{table.entity}").dtypes)
        for name, column in table.columns.items():
            found = actual.get(column["sourceColumn"], "nothing")
            assert found.split("(")[0] in fits[column["dataType"]], f"{table.name}[{name}] is {found} in Gold"
            checked += 1
    assert checked > 40
