"""Projects orders onto the daily files a source system would export.

Every column is text, as in a plain export: Silver owns the types. File names carry the date and
folders stay flat, because a scheduled refresh of a file-based materialized lake view does not see
files added to folders nested below a shortcut.
"""

import random
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from generator.simulation import Order, World, business_date

ENTITIES = {
    "orders": [
        "order_id",
        "customer_id",
        "store_id",
        "order_ts",
        "provider",
        "discount",
        "amount",
        "refund_amount",
        "status",
        "promised_minutes",
        "delivered_ts",
    ],
    "order_items": ["order_id", "product_id", "quantity", "unit_price"],
    "customers": ["customer_id", "customer_name", "email", "city", "segment"],
    "stores": ["store_id", "store_name", "city", "promised_minutes"],
    "products": ["product_id", "product_name", "category", "price"],
}


def defect(order: Order, seed: int, rate: float) -> str:
    """Which defect, if any, this order carries. All versions of an order carry the same one."""
    rng = random.Random(f"{seed}|defect|{order.order_id}")
    return rng.choice(["negative_amount", "no_customer", "bad_amount"]) if rng.random() < rate else ""


def order_row(order: Order, as_of: date, fault: str) -> dict:
    refunded = order.refunded_at is not None and business_date(order.refunded_at) <= as_of
    status = "cancelled" if order.cancelled_at else "refunded" if refunded else "delivered"
    return {
        "order_id": str(order.order_id),
        "customer_id": None if fault == "no_customer" else str(order.customer_id),
        "store_id": order.store.store_id,
        "order_ts": _text(order.placed_at),
        "provider": order.payments[-1].provider,
        "discount": str(order.discount),
        "amount": {"negative_amount": f"-{order.amount}", "bad_amount": "N/A"}.get(fault, str(order.amount)),
        "refund_amount": str(order.refund_amount) if refunded else "0",
        "status": status,
        "promised_minutes": str(order.store.promised_minutes),
        "delivered_ts": _text(order.delivered_at) if order.delivered_at else None,
    }


def write_files(
    orders: list[Order], world: World, folder: Path, first_day: date, days: int, defects: float = 0.0
) -> None:
    """One file per entity and business day. A refund sends the whole order again on the refund day."""
    new: dict[date, list[Order]] = {}
    changed: dict[date, list[Order]] = {}
    for o in orders:
        new.setdefault(business_date(o.placed_at), []).append(o)
        if o.refunded_at and business_date(o.refunded_at) != business_date(o.placed_at):
            changed.setdefault(business_date(o.refunded_at), []).append(o)
    known: set[int] = set()
    for n in range(days):
        day = first_day + timedelta(days=n)
        todays = new.get(day, [])
        rows = [order_row(o, day, defect(o, world.seed, defects)) for o in todays + changed.get(day, [])]
        _write(folder, "orders", day, rows)
        items = [
            {
                "order_id": str(o.order_id),
                "product_id": str(i.product_id),
                "quantity": str(i.quantity),
                "unit_price": str(i.unit_price),
            }
            for o in todays
            for i in o.items
        ]
        _write(folder, "order_items", day, items)
        joined = sorted({o.customer_id for o in todays} - known)
        known.update(joined)
        _write(folder, "customers", day, [_texts(world.customers[c - 1]) for c in joined])
        _write(folder, "stores", day, [_texts(s) for s in world.stores])
        _write(folder, "products", day, [_texts(p) for p in world.products])


def batch_truth(orders: list[Order], world: World, last_day: date, defects: float = 0.0) -> dict:
    """Gold's expected totals, computed from the simulation and not from any SQL."""
    good, bad = [], 0
    for o in orders:
        if defect(o, world.seed, defects):
            bad += 1
        else:
            good.append(o)
    completed = [o for o in good if o.delivered_at]

    def refund(o: Order) -> Decimal:
        known = o.refunded_at and business_date(o.refunded_at) <= last_day
        return o.refund_amount if known else Decimal(0)

    by_city_month: dict[str, Decimal] = {}
    for o in completed:
        key = f"{o.store.city}|{business_date(o.placed_at):%Y-%m}"
        by_city_month[key] = by_city_month.get(key, Decimal(0)) + o.amount - refund(o)

    history: dict[int, list[Order]] = {}
    for o in sorted(completed, key=lambda o: (o.placed_at, o.order_id)):
        history.setdefault(o.customer_id, []).append(o)
    # Only customers whose first order is at least 30 days old can be judged on a 30-day repeat.
    repeat = {"on_time": [0, 0], "late": [0, 0]}
    for theirs in history.values():
        first = theirs[0]
        if business_date(first.placed_at) + timedelta(days=30) > last_day:
            continue
        cell = repeat["late" if first.is_late else "on_time"]
        cell[0] += 1
        cell[1] += len(theirs) > 1 and theirs[1].placed_at <= first.placed_at + timedelta(days=30)

    def share(part: float, whole: int, digits: int) -> float | None:
        return round(part / whole, digits) if whole else None  # nothing to judge is not the same as 0

    net = sum(by_city_month.values(), Decimal(0))
    judged, repeated = (repeat["on_time"][n] + repeat["late"][n] for n in (0, 1))
    return {
        "orders": len(good),
        "orders_quarantined": bad,
        "orders_completed": len(completed),
        "order_items": sum(len(o.items) for o in good),
        "customers": len({o.customer_id for o in orders}),
        "net_revenue": str(net),
        "average_order_value": share(float(net), len(completed), 4),
        "late_delivery_share": share(sum(o.is_late for o in completed), len(completed), 6),
        "repeat_rate_30d": share(repeated, judged, 6),
        "repeat_rate_30d_after_on_time": share(repeat["on_time"][1], repeat["on_time"][0], 6),
        "repeat_rate_30d_after_late": share(repeat["late"][1], repeat["late"][0], 6),
        "net_revenue_by_city_month": {k: str(v) for k, v in sorted(by_city_month.items())},
    }


def _text(at: datetime) -> str:
    return at.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _texts(record) -> dict:
    return {k: str(v) for k, v in vars(record).items()}


def _write(folder: Path, entity: str, day: date, rows: list[dict]) -> None:
    schema = pa.schema([(c, pa.string()) for c in ENTITIES[entity]])
    target = folder / entity
    target.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), target / f"{entity}_{day}.parquet")
