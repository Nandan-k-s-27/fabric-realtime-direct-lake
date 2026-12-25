"""opslocal: runs the live and the batch path on a laptop, without Fabric."""

import argparse
import json
import os
import time
from datetime import UTC, datetime
from pathlib import Path

from generator.cli import TOPIC
from local.activator import Activator
from local.kusto import Kusto, KustoError, schema_script


def live(args) -> dict:
    """Plays Eventstream and the Activator: Kafka to the emulator, alert rules every few seconds.

    Start it first, then run `opsgen live` in a second terminal.
    """
    from confluent_kafka import Consumer
    from confluent_kafka.admin import AdminClient, NewTopic

    from generator.sinks import kafka_config

    local_kafka = kafka_config(auth="none")
    with Kusto(f"http://127.0.0.1:{os.environ.get('KUSTO_PORT', '18080')}", "ops") as kusto:
        kusto.recreate()
        kusto.apply(schema_script())
        admin = AdminClient(local_kafka)  # needs a name: the request dies with the client
        topics = admin.create_topics([NewTopic(args.topic, 4, 1)])
        if (error := topics[args.topic].exception(30)) and "TOPIC_ALREADY_EXISTS" not in str(error):
            raise SystemExit(f"cannot create the topic: {error}")
        group = f"opslocal-{time.time_ns()}"
        consumer = Consumer(local_kafka | {"group.id": group, "auto.offset.reset": "latest"})
        try:
            assigned = []
            consumer.subscribe([args.topic], on_assign=lambda _, partitions: assigned.extend(partitions))
            assign_deadline = time.monotonic() + 30
            while not assigned:
                if time.monotonic() >= assign_deadline:
                    raise SystemExit(f"timed out waiting for partition assignment on topic {args.topic!r}")
                consumer.poll(1)
            print(f"ready: reading {args.topic} for {args.minutes:g} minutes", flush=True)

            activator, alerts, received, consumer_errors = Activator(kusto), [], 0, 0
            end = time.monotonic() + args.minutes * 60
            next_check = time.monotonic() + args.every
            while time.monotonic() < end:
                batch = []
                for msg in consumer.consume(5000, timeout=args.batch_seconds):
                    if err := msg.error():
                        consumer_errors += 1
                        print(json.dumps({"kafka_error": str(err)}), flush=True)
                    else:
                        batch.append(msg.value())
                kusto.ingest(batch)
                received += len(batch)
                if time.monotonic() >= next_check and received:
                    now = datetime.now(UTC)
                    for rule, key in activator.evaluate():
                        alerts.append({"at": now.isoformat(timespec="seconds"), "rule": rule, "key": key})
                        print(json.dumps({"alert": alerts[-1]}), flush=True)
                    next_check = time.monotonic() + args.every
        finally:
            consumer.close()
        return {"received": received, "consumer_errors": consumer_errors, "alerts": alerts} | kusto.query(
            "RawIsAccountedFor()"
        )[0]


def gold(args) -> dict:
    """Builds Bronze to Gold with the Fabric notebooks and compares the totals with the generator's."""
    from local.lakehouse import build, local_spark

    data = Path(args.data)
    manifest = json.loads((data / "manifest.json").read_text(encoding="utf-8"))
    spark = local_spark()
    try:
        lake = build(spark, data)
        expected = json.dumps(manifest["batch"] | manifest["events"])
        lake.run("nb_checks", expected=expected, check_freshness=False)
        lake.sql("""
            SELECT s.city, COUNT_IF(o.is_completed) AS orders, SUM(o.net_amount) AS net_revenue,
                   ROUND(AVG(o.repeated_within_30d), 3) AS repeat_rate_30d
            FROM gold.fact_orders o JOIN gold.dim_store s ON s.store_key = o.store_key
            GROUP BY s.city ORDER BY net_revenue DESC""").show()
    finally:
        spark.stop()
    return {"result": "Gold matches the generator"}


def main() -> None:
    p = argparse.ArgumentParser(prog="opslocal", description=__doc__)
    sub = p.add_subparsers(required=True)

    v = sub.add_parser("live", help="Kafka to the Kusto emulator, with the alert rules")
    v.add_argument("--minutes", type=float, default=10)
    v.add_argument("--every", type=float, default=60, help="seconds between checks; the Activator uses 60")
    v.add_argument("--batch-seconds", type=float, default=10, help="as in kql/03_policies.kql")
    v.add_argument("--topic", default=TOPIC)
    v.set_defaults(run=live)

    g = sub.add_parser("gold", help=gold.__doc__)
    g.add_argument("--data", default="out/history", help="an output folder of `opsgen history`")
    g.set_defaults(run=gold)

    args = p.parse_args()
    try:
        print(json.dumps(args.run(args), indent=2, default=str))
    except (KustoError, OSError) as error:
        raise SystemExit(f"opslocal: {error}") from error


if __name__ == "__main__":
    main()
