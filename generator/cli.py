"""opsgen: writes history, streams live events, injects faults."""

import argparse
import json
import math
import os
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from confluent_kafka import KafkaException

from generator import sinks
from generator.batch import batch_truth, write_files
from generator.events import Faults, messages, stream_truth
from generator.simulation import (
    CITIES,
    IST,
    PROVIDERS,
    SilentStore,
    Spike,
    World,
    business_date,
    simulate_history,
    simulate_live,
)

TOPIC = os.environ.get("EVENTSTREAM_TOPIC", "app-events")  # Fabric makes up its own topic name


def history(args) -> dict:
    """Batch files, the matching events as JSON lines, and a manifest with the expected totals."""
    if args.days <= 0:
        raise ValueError(f"--days must be positive, got {args.days}")
    if args.customers < 0:
        raise ValueError(f"--customers must be non-negative, got {args.customers}")
    if not 0 <= args.defects <= 1:
        raise ValueError(f"--defects must be in [0, 1], got {args.defects}")
    world = World(args.seed, args.customers)
    first = args.first_day or business_date(datetime.now(UTC)) - timedelta(days=args.days)
    orders = simulate_history(world, first, args.days)
    out = Path(args.out)
    if (out / "landing").exists():
        raise SystemExit(f"{out / 'landing'} already exists; choose another --out or remove it")
    write_files(orders, world, out / "landing", first, args.days, args.defects)
    day_start = datetime(first.year, first.month, first.day, tzinfo=IST).astimezone(UTC)
    start = min((o.placed_at for o in orders), default=day_start)
    end = day_start + timedelta(days=args.days)
    sent = messages(orders, start, end, _faults(args), args.seed)
    payload = b"\n".join(m.body for m in sent) + b"\n" if sent else b""
    (out / "events.jsonl").write_bytes(payload)
    last = first + timedelta(days=args.days - 1)
    manifest = {
        "seed": args.seed,
        "first_day": str(first),
        "last_day": str(last),
        "batch": batch_truth(orders, world, last, args.defects),
        "events": stream_truth(sent),
    }
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return {k: v for k, v in manifest["batch"].items() if k != "net_revenue_by_city_month"} | manifest["events"]


def live(args) -> dict:
    """Streams events in real time, optionally with a payment spike and a silent store."""
    for name in ("minutes", "rate"):
        value = getattr(args, name)
        if not (math.isfinite(value) and value > 0):
            raise ValueError(f"--{name} must be a positive number, got {value}")
    if args.customers < 1:
        raise ValueError(f"--customers must be at least 1 to send orders, got {args.customers}")
    world = World(args.seed, args.customers)
    faults = _faults(args)
    start = datetime.now(UTC)
    end = start + timedelta(minutes=args.minutes)
    spike = silent = None
    if (args.spike or args.silent_store) and not (0 <= args.fault_after < args.minutes):
        raise ValueError(f"--fault-after must be in [0, {args.minutes}), got {args.fault_after}")
    if args.spike:
        city, _, provider = args.spike.partition("/")
        if city not in CITIES or provider not in PROVIDERS:
            raise ValueError(f"--spike takes CITY/PROVIDER from {list(CITIES)} and {list(PROVIDERS)}")
        if not (math.isfinite(args.spike_minutes) and args.spike_minutes > 0):
            raise ValueError(f"--spike-minutes must be a positive number, got {args.spike_minutes}")
        begin = start + timedelta(minutes=args.fault_after)
        spike = Spike(city, provider, begin, begin + timedelta(minutes=args.spike_minutes))
    if args.silent_store:
        valid_stores = {s.store_id for s in world.stores}
        if args.silent_store not in valid_stores:
            raise ValueError(f"--silent-store must be one of {sorted(valid_stores)}, got {args.silent_store!r}")
        silent = SilentStore(args.silent_store, start + timedelta(minutes=args.fault_after))
    orders = simulate_live(world, start, end, args.rate, spike, silent)
    sent = messages(orders, start, end, faults, args.seed)
    truth = stream_truth(sent)
    print(json.dumps({"sending": truth, "spike_starts": spike and spike.start.isoformat()}), flush=True)
    return truth | sinks.send(sent, args.topic)


def replay(args) -> dict:
    """Sends the events of a `history` run as fast as the endpoint accepts them."""
    from generator.events import Message

    now = datetime.now(UTC)
    batch = []
    with open(args.file, "rb") as lines:
        for line_no, raw in enumerate(lines, start=1):
            body = raw.strip()
            if not body:
                continue
            try:
                record = json.loads(body)
            except json.JSONDecodeError as exc:
                raise ValueError(f"{args.file}:{line_no}: invalid JSON: {exc}") from exc
            if not isinstance(record, dict):
                raise ValueError(f"{args.file}:{line_no}: expected JSON object")
            order_id = record.get("order_id")
            key = str(order_id) if order_id is not None else ""
            batch.append(Message(now, key, body, ""))
    return sinks.send(batch, args.topic, realtime=False)


def upload(args) -> dict:
    return {"files": sinks.upload(Path(args.folder), args.account, args.container)}


def _faults(args) -> Faults:
    return Faults(args.duplicates, args.late, args.missing_fields)


def main() -> None:
    p = argparse.ArgumentParser(prog="opsgen", description=__doc__)
    sub = p.add_subparsers(required=True)

    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--seed", type=int, default=7)
    common.add_argument("--customers", type=int, default=6000)
    common.add_argument("--duplicates", type=float, default=0.01, help="share of events sent twice")
    common.add_argument("--late", type=float, default=0.01, help="share sent 2 to 8 minutes late")
    common.add_argument("--missing-fields", type=float, default=0.002, help="share without id or time")

    h = sub.add_parser("history", parents=[common], help=history.__doc__)
    h.add_argument("--days", type=int, default=90)
    h.add_argument("--first-day", type=date.fromisoformat, help="default: the window ends yesterday")
    h.add_argument("--defects", type=float, default=0.002, help="share of orders with a broken row")
    h.add_argument("--out", default="out/history")
    h.set_defaults(run=history)

    v = sub.add_parser("live", parents=[common], help=live.__doc__)
    v.add_argument("--minutes", type=float, default=10)
    v.add_argument("--rate", type=float, default=240, help="orders per minute")
    v.add_argument("--fault-after", type=float, default=2, help="minutes before a spike or silence starts")
    v.add_argument("--spike", metavar="CITY/PROVIDER", help="for example Bengaluru/upi_fast")
    v.add_argument("--spike-minutes", type=float, default=5)
    v.add_argument("--silent-store", metavar="STORE_ID", help="for example S003")
    v.add_argument("--topic", default=TOPIC)
    v.set_defaults(run=live)

    r = sub.add_parser("replay", help=replay.__doc__)
    r.add_argument("--file", default="out/history/events.jsonl")
    r.add_argument("--topic", default=TOPIC)
    r.set_defaults(run=replay)

    u = sub.add_parser("upload", help=sinks.upload.__doc__)
    u.add_argument("--folder", default="out/history/landing")
    u.add_argument("--account", required=True)
    u.add_argument("--container", default="landing")
    u.set_defaults(run=upload)

    args = p.parse_args()
    try:
        print(json.dumps(args.run(args), indent=2))
    except (ValueError, RuntimeError, OSError, KafkaException) as exc:
        raise SystemExit(f"opsgen: {exc}") from exc


if __name__ == "__main__":
    main()
