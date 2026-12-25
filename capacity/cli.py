"""opscap: runs the capacity experiment and writes its report. Everything except `report` costs money."""

import argparse
import json
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

import httpx

from capacity import workload
from capacity.azure import SCOPE, Capacity
from deploy.fabric import Fabric, entra_token

ROOT = Path(__file__).parents[1]
RESULTS = ROOT / "capacity" / "results"
REPORT = ROOT / "docs" / "capacity-report.md"
START, END = "<!-- results:start -->", "<!-- results:end -->"
MAX_MINUTES = 60


def _fmt_delay(values: dict | None) -> str:
    if not values or values.get("p50") is None or values.get("p95") is None:
        return "not measured"
    return f"{values['p50']} s / {values['p95']} s"


ROWS = {
    "Events sent and arrived": lambda r: f"{r['events_sent']:,} / {r['events_arrived']:,}",
    "Event to Eventhouse table, p50 / p95": lambda r: _fmt_delay(r["event_to_table_seconds"]),
    "Gold refresh": lambda r: f"{r['gold_refresh_seconds']} s",
    "Report query, cold p50 / p95": lambda r: _fmt_delay(r["report"]["cold_seconds"]),
    "Report query, warm p50 / p95": lambda r: _fmt_delay(r["report"]["warm_seconds"]),
    "Seconds to pause": lambda r: r["pause"]["seconds_to_pause"],
    "Report while paused": lambda r: r["pause"]["report_while_paused"],
    "Seconds from resume to a working report": lambda r: r["pause"]["seconds_until_report_works"],
    # Two numbers no API returns. Type them in from the Capacity Metrics app and from Cost Management.
    "Capacity units used by the workload": lambda r: r["manual"]["capacity_unit_seconds"],
    "Billed after the pause": lambda r: r["manual"]["billed_after_pause"],
}


def save(result: dict, sku: str, path: Path | None = None) -> Path:
    RESULTS.mkdir(parents=True, exist_ok=True)
    path = path or RESULTS / f"{sku}_{datetime.now(UTC):%Y%m%dT%H%M%S}.json"
    path.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    return path


def _pause_with_retry(capacity: Capacity, attempts: int = 3, sleep=time.sleep) -> dict | None:
    last_error: Exception | None = None
    for attempt in range(attempts):
        try:
            capacity.pause()
            return capacity.status()
        except Exception as error:
            last_error = error
            if attempt < attempts - 1:
                sleep(5 * (attempt + 1))
    print(
        f"WARNING: FAILED TO PAUSE CAPACITY ({last_error}). CHECK THE AZURE PORTAL IMMEDIATELY!",
        file=sys.stderr,
        flush=True,
    )
    return None


def experiment(args) -> dict:
    """Scale, run the workload, pause straight after it, resume. The capacity is paused at the end."""
    if args.minutes <= 0:
        raise ValueError("--minutes must be positive")
    if args.minutes > MAX_MINUTES and not getattr(args, "allow_long", False):
        raise ValueError(f"--minutes {args.minutes} exceeds {MAX_MINUTES}; pass --allow-long to override")

    final_status: dict | None = None
    with Capacity(entra_token(SCOPE)) as capacity, Fabric(entra_token()) as fabric:
        try:
            capacity.resume()
            capacity.scale(args.sku)
            result = {"sku": args.sku} | workload.run(fabric, args.workspace, entra_token, args.minutes)
            result["manual"] = {"capacity_unit_seconds": None, "billed_after_pause": None}
            saved = save(result, args.sku)  # paid for already: a failure below must not lose it
            ask = workload.report_client(fabric, fabric.workspace(args.workspace), entra_token(workload.DAX_SCOPE))
            try:
                query = workload.QUERIES["month cards"]
                pause: dict = {"seconds_to_pause": capacity.pause()}
                try:
                    ask(query)
                    pause["report_while_paused"] = "works"
                except httpx.HTTPStatusError as error:
                    pause["report_while_paused"] = f"fails: HTTP {error.response.status_code}"
                except Exception as error:
                    pause["report_while_paused"] = f"error: {type(error).__name__}"
                start = time.monotonic()
                capacity.resume()
                while time.monotonic() - start < 900:
                    try:
                        ask(query)
                        pause["seconds_until_report_works"] = round(time.monotonic() - start, 1)
                        break
                    except httpx.HTTPError:  # also a dropped connection or a timeout, while it wakes up
                        time.sleep(5)
                result["pause"] = pause
                save(result, args.sku, saved)
            finally:
                close = getattr(ask, "close", None)
                if close:
                    close()
        finally:
            # Never leave a paid capacity running, even if resume/scale or workload fails.
            final_status = _pause_with_retry(capacity)
    if final_status is None:
        raise RuntimeError(f"results are in {saved}, but the capacity may still be running and costing money")
    return {
        "saved": str(saved),
        "final_status": final_status,
        "next": "fill in `manual`, then run `opscap report`",
    }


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
        # A run that stopped before the pause test must not replace a complete one.
        if "pause" in result or "pause" not in results.get(result["sku"], {}):
            results[result["sku"]] = result
    body = table(results) if results else "No run yet. This table is written by `opscap report`."
    text = REPORT.read_text(encoding="utf-8")
    if text.count(START) != 1 or text.count(END) != 1 or text.index(START) >= text.index(END):
        raise ValueError(f"{REPORT} must contain exactly one {START} before one {END}")
    before = text.split(START, 1)[0]
    after = text.split(END, 1)[1]
    REPORT.write_text(f"{before}{START}\n{body}\n{END}{after}", encoding="utf-8", newline="\n")
    return {"runs": len(results)}


def main() -> None:
    p = argparse.ArgumentParser(prog="opscap", description=__doc__)
    sub = p.add_subparsers(required=True)

    e = sub.add_parser("experiment", help=experiment.__doc__)
    e.add_argument("--sku", choices=["F2", "F4"], required=True)
    e.add_argument("--workspace", default="ops-dev")
    e.add_argument("--minutes", type=float, default=workload.MINUTES)
    e.add_argument("--allow-long", action="store_true", help=f"allow --minutes above {MAX_MINUTES}")
    e.set_defaults(run=experiment)

    for name, action in (("status", Capacity.status), ("pause", Capacity.pause), ("resume", Capacity.resume)):
        s = sub.add_parser(name)

        def _run(_, action=action):
            with Capacity(entra_token(SCOPE)) as capacity:
                return {"result": action(capacity)}

        s.set_defaults(run=_run)

    sub.add_parser("report", help=report.__doc__).set_defaults(run=report)

    args = p.parse_args()
    try:
        print(json.dumps(args.run(args), indent=2))
    except (RuntimeError, ValueError, OSError, httpx.HTTPError) as error:
        raise SystemExit(f"opscap: {error}") from error


if __name__ == "__main__":
    main()
