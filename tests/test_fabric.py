"""Runs against a real workspace after a merge: FABRIC_WORKSPACE=ops-dev pytest -m fabric

`opsdeploy check` covers Gold and the semantic model. This file covers the live path.
The spike test sends events for about eight minutes and needs the EVENTSTREAM_* settings.
"""

import os
import threading
import time
from datetime import UTC, datetime, timedelta

import pytest

from generator import sinks
from generator.cli import TOPIC
from generator.events import Faults, messages
from generator.simulation import Spike, World, simulate_live
from local.activator import Activator
from local.kusto import Kusto

pytestmark = [
    pytest.mark.fabric,
    pytest.mark.skipif(not os.environ.get("FABRIC_WORKSPACE"), reason="FABRIC_WORKSPACE is not set"),
]


@pytest.fixture(scope="module")
def eventhouse():
    from deploy.fabric import Fabric, entra_token

    fabric = Fabric(entra_token())
    workspace = fabric.workspace(os.environ["FABRIC_WORKSPACE"])
    database = fabric.item(workspace, "KQLDatabase", "eh_ops")
    details = fabric.call("GET", f"workspaces/{workspace}/kqlDatabases/{database}").json()
    token = entra_token("https://api.kusto.windows.net/.default")
    return Kusto(details["properties"]["queryServiceUri"], "eh_ops", token)


def test_every_message_is_accounted_for(eventhouse):
    """Raw is kept for 7 days and AppEvents for two years, so only the last day can be compared."""
    window = "ingestion_time() between (ago(1d) .. ago(5m))"
    row = eventhouse.query(f"""
        print raw = toscalar(AppEventsRaw | where {window} | count),
              parsed = toscalar(AppEvents | where {window} | count),
              rejected = toscalar(AppEventsRejected | where {window} | count)""")[0]
    assert row["raw"] == row["parsed"] + row["rejected"]


def test_no_message_failed_before_the_raw_table(eventhouse):
    """A message that is not JSON never reaches AppEventsRaw, so the counts above cannot show it."""
    assert eventhouse.command(".show ingestion failures | where FailedOn > ago(1d) | project Table, Details") == []


def test_no_event_is_counted_twice(eventhouse):
    assert eventhouse.query("DuplicateEvents()") == []


@pytest.mark.skipif(not os.environ.get("EVENTSTREAM_BOOTSTRAP"), reason="EVENTSTREAM_BOOTSTRAP is not set")
def test_a_spike_is_detected_once_within_five_minutes(eventhouse):
    start = datetime.now(UTC)
    end = start + timedelta(minutes=8)
    spike = Spike("Bengaluru", "upi_fast", start + timedelta(minutes=2), end)
    sent = messages(simulate_live(World(), start, end, 240, spike), start, end, Faults(duplicates=0.01, late=0.01))
    sender = threading.Thread(target=sinks.send, args=(sent, TOPIC), daemon=True)
    sender.start()
    activator, alerts = Activator(eventhouse), []
    deadline = datetime.now(UTC) + timedelta(minutes=15)
    while sender.is_alive() and datetime.now(UTC) < deadline:
        time.sleep(30)
        now = datetime.now(UTC)
        alerts += [(now, key) for rule, key in activator.evaluate() if rule == "Payment failures"]
    assert not sender.is_alive(), "sender did not finish within 15 minutes"
    assert [key for _, key in alerts] == ["Bengaluru / upi_fast"]
    assert alerts[0][0] - spike.start <= timedelta(minutes=5)
