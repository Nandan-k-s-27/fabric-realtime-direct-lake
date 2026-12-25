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
    assert "20 of 20 checks pass" in printed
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
        ("gold.fact_order_items", "SELECT * FROM {0} WHERE order_id % 50 <> 0", "items add up to the order"),
        (
            "gold.fact_orders",
            "SELECT * EXCEPT (status), IF(order_id % 50 = 0, 'shipped', status) AS status FROM {0}",
            "every status is known",
        ),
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
            kind = found.split("(")[0]
            assert kind in fits[column["dataType"]], f"{table.name}[{name}] is {found} in Gold"
            if column["dataType"] == "decimal":
                precision, scale = map(int, found.removeprefix("decimal(").removesuffix(")").split(","))
                assert precision <= 19 and scale <= 4, f"{table.name}[{name}] is {found}, exceeds fixed decimal(19,4)"
            checked += 1
    assert checked > 40


def test_null_and_unnormalized_order_ids_do_not_collapse_or_duplicate(built):
    """NULL/unparseable order_ids stay in quarantine; zero-padded duplicates collapse into one order."""
    import re

    from local.lakehouse import cells, statements

    lake, _ = built
    spark = lake.spark
    orig_orders = lake.sql("SELECT * FROM bronze.orders")
    orig_events = lake.sql("SELECT * FROM bronze.app_events")
    silver_sql = [s for lang, src in cells("nb_silver") if lang == "sql" for s in statements(src)]
    try:
        base_quarantine = lake.sql("SELECT COUNT(*) FROM quarantine.orders").collect()[0][0]
        base_silver = lake.sql("SELECT COUNT(*) FROM silver.orders").collect()[0][0]
        sample = lake.sql("SELECT * FROM bronze.orders WHERE TRY_CAST(order_id AS BIGINT) IS NOT NULL LIMIT 1")
        sample.createOrReplaceTempView("_sample_order")
        # Pure Spark SQL avoids spawning a Python worker on Windows.
        bad_orders = spark.sql("""
            SELECT CAST(NULL AS STRING) AS order_id, CAST(NULL AS STRING) AS customer_id,
                   store_id, order_ts, provider, discount, amount, refund_amount, status,
                   promised_minutes, delivered_ts, file_date
            FROM _sample_order
            UNION ALL
            SELECT 'BAD_ID' AS order_id, '1' AS customer_id,
                   store_id, order_ts, provider, discount, amount, refund_amount, status,
                   promised_minutes, delivered_ts, file_date
            FROM _sample_order
            UNION ALL
            SELECT CONCAT('00', order_id) AS order_id, customer_id,
                   store_id, order_ts, provider, discount, amount, refund_amount, status,
                   promised_minutes, delivered_ts, file_date
            FROM _sample_order
            UNION ALL
            SELECT order_id, customer_id,
                   store_id, '9999-01-01T00:00:00.000Z' AS order_ts, provider, discount, amount, refund_amount, status,
                   promised_minutes, delivered_ts, file_date
            FROM _sample_order
            UNION ALL
            SELECT CONCAT('9', order_id) AS order_id, customer_id,
                   store_id, '9999-01-01T00:00:00.000Z' AS order_ts, provider, discount, amount, refund_amount, status,
                   promised_minutes, delivered_ts, file_date
            FROM _sample_order
        """)
        lake.view("bronze.orders", orig_orders.unionByName(bad_orders))
        bad_event = orig_events.limit(1).selectExpr(
            "'bad-amount-evt' AS event_id",
            "'payment_failed' AS event_type",
            "event_time",
            "order_id",
            "store_id",
            "city",
            "provider",
            "CAST(NULL AS DECIMAL(18, 2)) AS amount",
            "ingested_at",
        )
        lake.view("bronze.app_events", orig_events.unionByName(bad_event))
        for stmt in silver_sql:
            if not re.match(r"CREATE SCHEMA", stmt):
                lake.sql(stmt)
        lake.run("nb_gold")

        assert lake.sql("SELECT COUNT(*) FROM silver.orders").collect()[0][0] == base_silver
        assert lake.sql("SELECT COUNT(*) FROM quarantine.orders").collect()[0][0] == base_quarantine + 3
        assert lake.sql("SELECT YEAR(MAX(date)) FROM gold.dim_date").collect()[0][0] == 2026
        bad_kept = lake.sql("SELECT order_id_as_sent FROM quarantine.orders WHERE order_id IS NULL").collect()
        assert {r["order_id_as_sent"] for r in bad_kept} >= {None, "BAD_ID"}
        assert lake.sql("SELECT COUNT(*) FROM silver.payments WHERE event_id = 'bad-amount-evt'").collect()[0][0] == 1
        lake.run("nb_checks", check_freshness=False)
    finally:
        lake.view("bronze.orders", orig_orders)
        lake.view("bronze.app_events", orig_events)
        for stmt in silver_sql:
            if not re.match(r"CREATE SCHEMA", stmt):
                lake.sql(stmt)
        lake.run("nb_gold")


def test_a_short_history_matches_although_no_repeat_rate_exists(built, tmp_path, capsys):
    """Last in this file: it replaces the tables that the other tests read."""
    world, days = World(customers=150), 8
    orders = simulate_history(world, FIRST, days)
    write_files(orders, world, tmp_path / "landing", FIRST, days)
    start = min(o.placed_at for o in orders)
    sent = messages(orders, start, max(o.placed_at for o in orders) + timedelta(hours=1), Faults())
    (tmp_path / "events.jsonl").write_bytes(b"\n".join(m.body for m in sent) + b"\n")
    truth = batch_truth(orders, world, FIRST + timedelta(days=days - 1)) | stream_truth(sent)
    assert truth["repeat_rate_30d"] is None
    run_checks(build(built[0].spark, tmp_path), truth)
    assert "14 of 14 totals match the generator" in capsys.readouterr().out
