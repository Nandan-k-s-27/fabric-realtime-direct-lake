"""opscap: runs the capacity experiment and writes its report. Everything except `report` costs money."""

import argparse
import json
import time
from datetime import UTC, datetime
from pathlib import Path

from capacity import workload
from capacity.azure import SCOPE, Capacity
from deploy.fabric import Fabric, entra_token

ROOT = Path(__file__).parents[1]
RESULTS = ROOT / "capacity" / "results"
REPORT = ROOT / "docs" / "capacity-report.md"
START, END = "<!-- results:start -->", "<!-- results:end -->"

ROWS = {
    "Events sent and arrived": lambda r: f"{r['events_sent']:,} / {r['events_arrived']:,}",
    "Event to Eventhouse table, p50 / p95": lambda r: "{p50} s / {p95} s".format(**r["event_to_table_seconds"]),
    "Gold refresh": lambda r: f"{r['gold_refresh_seconds']} s",
    "Report query, cold p50 / p95": lambda r: "{p50} s / {p95} s".format(**r["report"]["cold_seconds"]),
    "Report query, warm p50 / p95": lambda r: "{p50} s / {p95} s".format(**r["report"]["warm_seconds"]),
    "Seconds to pause": lambda r: r["pause"]["seconds_to_pause"],
    "Report while paused": lambda r: r["pause"]["report_while_paused"],
    "Seconds from resume to a working report": lambda r: r["pause"]["seconds_until_report_works"],
    # Two numbers no API returns. Type them in from the Capacity Metrics app and from Cost Management.
    "Capacity units used by the workload": lambda r: r["manual"]["capacity_unit_seconds"],
    "Billed after the pause": lambda r: r["manual"]["billed_after_pause"],
}


def save(result: dict, sku: str) -> Path:
    RESULTS.mkdir(parents=True, exist_ok=True)
    path = RESULTS / f"{sku}_{datetime.now(UTC):%Y%m%dT%H%M}.json"
    path.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    return path


def experiment(args) -> dict:
    """Scale, run the workload, pause straight after it, resume. The capacity is paused at the end."""
    capacity, fabric = Capacity(entra_token(SCOPE)), Fabric(entra_token())
    capacity.resume()
    capacity.scale(args.sku)
    try:
        result = {"sku": args.sku} | workload.run(fabric, args.workspace, entra_token, args.minutes)
        ask = workload.report_client(fabric, fabric.workspace(args.workspace), entra_token(workload.DAX_SCOPE))
        query = workload.QUERIES["month cards"]
        pause = {"seconds_to_pause": capacity.pause()}
        try:
            ask(query)
            pause["report_while_paused"] = "works"
        except Exception as error:
            pause["report_while_paused"] = f"fails: {type(error).__name__}"
        start = time.monotonic()
        capacity.resume()
        while time.monotonic() - start < 900:
            try:
                ask(query)
                pause["seconds_until_report_works"] = round(time.monotonic() - start, 1)
                break
            except Exception:
                time.sleep(5)
        result["pause"] = pause
        result["manual"] = {"capacity_unit_seconds": None, "billed_after_pause": None}
        return {"saved": str(save(result, args.sku)), "next": "fill in `manual`, then run `opscap report`"}
    finally:
        capacity.pause()  # never leave a paid capacity running
        print(json.dumps(capacity.status()), flush=True)


def table(results: dict[str, dict]) -> str:
    """The newest result per size. A value that was not measured stays visibly empty."""
    skus = sorted(results)
    lines = [f"| Measure | {' | '.join(skus)} |", "|---|" + "---|" * len(skus)]
    for label, read in ROWS.items():
        cells = []
        for sku in skus:
            try:
                value = read(results[sku])
            except KeyError:
                value = None
            cells.append("not measured" if value is None else str(value))
        lines.append(f"| {label} | {' | '.join(cells)} |")
    lines.append(f"| Date | {' | '.join(results[s]['started_at'][:10] for s in skus)} |")
    return "\n".join(lines)


def report(args) -> dict:
    """Rewrites the results table in docs/capacity-report.md from capacity/results/."""
    results = {}
    for path in sorted(RESULTS.glob("*.json")):
        result = json.loads(path.read_text(encoding="utf-8"))
        results[result["sku"]] = result
    body = table(results) if results else "No run yet. This table is written by `opscap report`."
    text = REPORT.read_text(encoding="utf-8")
    before, after = text.split(START)[0], text.split(END)[1]
    REPORT.write_text(f"{before}{START}\n{body}\n{END}{after}", encoding="utf-8", newline="\n")
    return {"runs": len(results)}


def main() -> None:
    p = argparse.ArgumentParser(prog="opscap", description=__doc__)
    sub = p.add_subparsers(required=True)

    e = sub.add_parser("experiment", help=experiment.__doc__)
    e.add_argument("--sku", choices=["F2", "F4"], required=True)
    e.add_argument("--workspace", default="ops-dev")
    e.add_argument("--minutes", type=float, default=workload.MINUTES)
    e.set_defaults(run=experiment)

    for name, action in (("status", Capacity.status), ("pause", Capacity.pause), ("resume", Capacity.resume)):
        s = sub.add_parser(name)
        s.set_defaults(run=lambda _, action=action: {"result": action(Capacity(entra_token(SCOPE)))})

    sub.add_parser("report", help=report.__doc__).set_defaults(run=report)

    args = p.parse_args()
    print(json.dumps(args.run(args), indent=2))


if __name__ == "__main__":
    main()
