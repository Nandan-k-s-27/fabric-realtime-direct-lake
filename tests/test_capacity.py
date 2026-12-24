import json

import httpx
import pytest

from capacity import cli, workload
from capacity.azure import Capacity


class FakeAzure:
    """One capacity. Pausing and resuming takes two polls, as in Azure it takes a while."""

    def __init__(self, sku="F2", state="Active"):
        self.sku, self.state, self.next, self.calls = sku, state, [], []

    def handle(self, request):
        action = request.url.path.split("/capacities/fabcap")[1]
        assert request.url.params["api-version"]
        if request.method == "GET":
            if self.next:
                self.state = self.next.pop(0)
            return httpx.Response(200, json={"sku": {"name": self.sku}, "properties": {"state": self.state}})
        self.calls.append(action or "scale")
        if self.state == "Failed":
            return httpx.Response(202)
        if action:
            self.next = {"/suspend": ["Pausing", "Paused"], "/resume": ["Resuming", "Active"]}[action]
        else:
            self.sku, self.next = json.loads(request.content)["sku"]["name"], ["Scaling", "Active"]
        return httpx.Response(202)


@pytest.fixture
def capacity(monkeypatch):
    for name, value in (
        ("AZURE_SUBSCRIPTION_ID", "sub"),
        ("AZURE_RESOURCE_GROUP", "group"),
        ("FABRIC_CAPACITY_NAME", "fabcap"),
    ):
        monkeypatch.setenv(name, value)
    return lambda azure: Capacity(lambda: "token", httpx.MockTransport(azure.handle), sleep=lambda _: None)


def test_each_action_waits_for_the_final_state(capacity):
    azure = FakeAzure()
    client = capacity(azure)
    client.scale("F4")
    assert client.status() == {"sku": "F4", "state": "Active"}
    client.pause()
    assert client.status()["state"] == "Paused"
    client.resume()
    assert client.status()["state"] == "Active"
    assert azure.calls == ["scale", "/suspend", "/resume"]


def test_nothing_is_sent_when_the_state_is_already_right(capacity):
    azure = FakeAzure(state="Paused")
    capacity(azure).pause()
    assert azure.calls == []


def test_a_failed_capacity_is_reported(capacity):
    with pytest.raises(RuntimeError, match="Failed"):
        capacity(FakeAzure(state="Failed")).scale("F4")


def test_the_workload_asks_twenty_queries_and_separates_cold_from_warm():
    ticks = iter(range(1000))
    asked = []
    result = workload.report_queries(asked.append, clock=lambda: next(ticks))
    assert len(asked) == result["queries"] == 20
    assert asked[:5] == list(workload.QUERIES.values())
    assert result["cold_seconds"] == result["warm_seconds"] == {"p50": 1, "p95": 1}


def test_the_report_never_hides_a_missing_measurement(tmp_path, monkeypatch):
    page = tmp_path / "report.md"
    page.write_text(f"before\n{cli.START}\nprevious table\n{cli.END}\nafter\n", encoding="utf-8")
    monkeypatch.setattr(cli, "REPORT", page)
    monkeypatch.setattr(cli, "RESULTS", tmp_path)
    run = {
        "sku": "F2",
        "started_at": "2027-01-02T10:00:00+00:00",
        "events_sent": 1000,
        "events_arrived": 1000,
        "event_to_table_seconds": {"p50": 1, "p95": 2},
        "gold_refresh_seconds": 3,
        "report": {"cold_seconds": {"p50": 1, "p95": 2}, "warm_seconds": {"p50": 1, "p95": 2}},
        "manual": {"capacity_unit_seconds": None, "billed_after_pause": None},
    }
    cli.save(run, "F2")
    assert cli.report(None) == {"runs": 1}
    text = page.read_text(encoding="utf-8")
    assert "previous table" not in text and text.startswith("before") and text.endswith("after\n")
    assert "| Gold refresh | 3 s |" in text
    assert "| Seconds to pause | not measured |" in text
    assert "| Billed after the pause | not measured |" in text
