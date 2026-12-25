"""Projects orders onto the live event stream, with faults that can be switched on one by one."""

import json
import math
import random
import uuid
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta

from generator.simulation import Order

EVENT_TYPES = (
    "order_placed",
    "payment_succeeded",
    "payment_failed",
    "order_packed",
    "order_dispatched",
    "order_delivered",
    "order_cancelled",
    "refund_issued",
)
_NAMESPACE = uuid.UUID("6f0e6f3e-3f0a-4a52-9f38-0d5d1a3b7c11")


@dataclass(frozen=True)
class Faults:
    """Share of events hit by each fault. An event gets at most one."""

    duplicates: float = 0.0
    late: float = 0.0
    missing_fields: float = 0.0

    def __post_init__(self) -> None:
        values = (self.duplicates, self.late, self.missing_fields)
        if not all(math.isfinite(v) and 0.0 <= v <= 1.0 for v in values):
            raise ValueError(f"Fault shares must be finite numbers in [0, 1], got {values}")
        if sum(values) > 1.0:
            raise ValueError(f"Fault shares must sum to at most 1.0, got {sum(values):.4f}")


@dataclass(frozen=True)
class Message:
    send_at: datetime
    key: str
    body: bytes
    fault: str  # "", "duplicate", "late" or "missing_field"


def order_events(order: Order, start: datetime | None = None, end: datetime | None = None) -> Iterator[dict]:
    """The clean events of one order in [start, end). Ids are derived from the order, so a rerun repeats them."""
    provider = order.payments[-1].provider
    timeline = [("order_placed", order.placed_at, "", order.amount)]
    for p in order.payments:
        kind = "payment_succeeded" if p.succeeded else "payment_failed"
        timeline.append((kind, p.at, p.provider, order.amount))
    for kind, at in (
        ("order_packed", order.packed_at),
        ("order_dispatched", order.dispatched_at),
        ("order_delivered", order.delivered_at),
        ("order_cancelled", order.cancelled_at),
    ):
        if at:
            timeline.append((kind, at, "", order.amount))
    if order.refunded_at:
        timeline.append(("refund_issued", order.refunded_at, provider, order.refund_amount))
    for n, (kind, at, by, amount) in enumerate(timeline):
        if (start and at < start) or (end and at >= end):
            continue
        yield {
            "event_id": str(uuid.uuid5(_NAMESPACE, f"{order.order_id}|{n}|{kind}")),
            "event_type": kind,
            "event_time": at,
            "order_id": str(order.order_id),
            "store_id": order.store.store_id,
            "city": order.store.city,
            "provider": by,
            "amount": float(amount),
        }


def messages(orders: Iterable[Order], start: datetime, end: datetime, faults: Faults, seed: int = 7) -> list[Message]:
    """Everything to send for events that happen in [start, end), in sending order."""
    out = []
    for order in orders:
        for event in order_events(order, start, end):
            at = event["event_time"]
            rng = random.Random(f"{seed}|{event['event_id']}")
            roll, key = rng.random(), event["order_id"]
            event["event_time"] = at.isoformat(timespec="milliseconds").replace("+00:00", "Z")
            if roll < faults.duplicates:
                body = json.dumps(event).encode()
                out.append(Message(at, key, body, ""))
                out.append(Message(at + timedelta(seconds=rng.uniform(1, 30)), key, body, "duplicate"))
            elif roll < faults.duplicates + faults.late:
                delay = timedelta(minutes=rng.uniform(2, 8))
                out.append(Message(at + delay, key, json.dumps(event).encode(), "late"))
            elif roll < faults.duplicates + faults.late + faults.missing_fields:
                del event[rng.choice(["event_id", "event_time"])]
                out.append(Message(at, key, json.dumps(event).encode(), "missing_field"))
            else:
                out.append(Message(at, key, json.dumps(event).encode(), ""))
    out.sort(key=lambda m: m.send_at)
    return out


def stream_truth(sent: Iterable[Message]) -> dict:
    """What the Eventhouse must show once every message has arrived."""
    sent = list(sent)
    unique = [json.loads(m.body) for m in sent if m.fault in ("", "late")]
    kinds = [e["event_type"] for e in unique]
    return {
        "messages": len(sent),
        "duplicates": sum(m.fault == "duplicate" for m in sent),
        "late": sum(m.fault == "late" for m in sent),
        "rejected": sum(m.fault == "missing_field" for m in sent),
        "parsed": sum(m.fault != "missing_field" for m in sent),
        "unique_events": len(unique),
        "payment_attempts": kinds.count("payment_succeeded") + kinds.count("payment_failed"),
        "payment_failures": kinds.count("payment_failed"),
    }
