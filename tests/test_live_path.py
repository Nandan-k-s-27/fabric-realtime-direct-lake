"""The two command-line programs together, over a real Kafka broker: opsgen sends, opslocal receives and alerts."""

import json
import os
import subprocess
import sys

import pytest
from confluent_kafka.admin import AdminClient
from conftest import unavailable

from generator.sinks import kafka_config

pytestmark = [pytest.mark.kafka, pytest.mark.kusto, pytest.mark.xdist_group("live")]


def test_everything_sent_arrives_once_in_the_tables(new_database):
    try:
        AdminClient(kafka_config()).list_topics(timeout=5)
    except Exception:
        unavailable("Kafka is not running: docker compose up -d --wait kafka")
    env = os.environ | {"EVENTSTREAM_TOPIC": f"test-{os.getpid()}", "PYTHONUTF8": "1"}
    receive = [sys.executable, "-m", "local.cli", "live", "--minutes", "1", "--batch-seconds", "3", "--every", "10"]
    # A repeat follows up to 30 seconds after its event, so the last message leaves after 42 of the 60 seconds.
    send = [sys.executable, "-m", "generator.cli", "live", "--minutes", "0.2", "--late", "0", "--duplicates", "0.05"]
    receiver = subprocess.Popen(receive, stdout=subprocess.PIPE, text=True, env=env)
    try:
        assert receiver.stdout.readline().startswith("ready")
        sender = subprocess.run(send, capture_output=True, text=True, env=env, check=True, timeout=120)
        lines, _ = receiver.communicate(timeout=180)
    finally:
        receiver.kill()
    sent = json.loads("{" + sender.stdout.split("\n{", 1)[1])
    result = json.loads("{" + ("\n" + lines).split("\n{\n", 1)[1])
    assert sent["duplicates"] > 0 and sent["acknowledged"] == sent["messages"]
    assert result["received"] == result["raw"] == sent["messages"]
    assert (result["parsed"], result["rejected"]) == (sent["parsed"], sent["rejected"])
    assert result["alerts"] == []
