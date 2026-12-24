"""opsgen: writes history, streams live events, injects faults."""

import argparse
import json
import os
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from generator import sinks
from generator.batch import batch_truth, write_files
from generator.events import Faults, messages, stream_truth
from generator.simulation import (
    CITIES,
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
    world = World(args.seed, args.customers)
    first = args.first_day or business_date(datetime.now(UTC)) - timedelta(days=args.days)
    orders = simulate_history(world, first, args.days)
    out = Path(args.out)
    if (out / "landing").exists():
        raise SystemExit(f"{out / 'landing'} already exists; choose another --out or remove it")
    write_files(orders, world, out / "landing", first, args.days, args.defects)
    start = min(o.placed_at for o in orders)
    end = datetime.combine(first + timedelta(days=args.days), datetime.min.time(), UTC) - timedelta(hours=5.5)
    sent = messages(orders, start, end, _faults(args), args.seed)
    (out / "events.jsonl").write_bytes(b"\n".join(m.body for m in sent) + b"\n")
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
    start = datetime.now(UTC)
    end = start + timedelta(minutes=args.minutes)
    spike = silent = None
    if args.spike:
        city, _, provider = args.spike.partition("/")
        if city not in CITIES or provider not in PROVIDERS:
            raise SystemExit(f"--spike takes CITY/PROVIDER from {list(CITIES)} and {list(PROVIDERS)}")
        begin = start + timedelta(minutes=args.fault_after)
        spike = Spike(city, provider, begin, begin + timedelta(minutes=args.spike_minutes))
    if args.silent_store:
        silent = SilentStore(args.silent_store, start + timedelta(minutes=args.fault_after))
    orders = simulate_live(World(args.seed, args.customers), start, end, args.rate, spike, silent)
    sent = messages(orders, start, end, _faults(args), args.seed)
    truth = stream_truth(sent)
    print(json.dumps({"sending": truth, "spike_starts": spike and spike.start.isoformat()}), flush=True)
    return truth | sinks.send(sent, args.topic)


def replay(args) -> dict:
    """Sends the events of a `history` run as fast as the endpoint accepts them."""
    from generator.events import Message

    now = datetime.now(UTC)
    with open(args.file, "rb") as lines:
        batch = (Message(now, json.loads(x).get("order_id", ""), x.rstrip(), "") for x in lines)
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
    print(json.dumps(args.run(args), indent=2))


if __name__ == "__main__":
    main()
