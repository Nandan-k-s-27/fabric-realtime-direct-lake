import argparse
import json
from unittest.mock import patch

import httpx
import pytest

from capacity import cli, workload
from capacity.azure import Capacity


class FakeAzure:
    """One capacity. Pausing and resuming takes two polls, as in Azure it takes a while."""

    def __init__(self, sku="F2", state="Active", transient_errors=0):
        self.sku, self.state, self.next, self.calls = sku, state, [], []
        self.transient_errors = transient_errors

    def handle(self, request):
        action = request.url.path.split("/capacities/fabcap")[1]
        assert request.url.params["api-version"]
        if self.transient_errors > 0:
            self.transient_errors -= 1
            return httpx.Response(503, headers={"Retry-After": "1"})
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
            final = "Paused" if self.state == "Paused" else "Active"
            self.sku, self.next = json.loads(request.content)["sku"]["name"], ["Scaling", final]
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


def test_scaling_a_paused_capacity_waits_for_paused(capacity):
    azure = FakeAzure(sku="F2", state="Paused")
    client = capacity(azure)
    client.scale("F4")
    assert client.status() == {"sku": "F4", "state": "Paused"}


def test_capacity_retries_transient_503(capacity):
    azure = FakeAzure(transient_errors=2)
    assert capacity(azure).status() == {"sku": "F2", "state": "Active"}


def test_nothing_is_sent_when_the_state_is_already_right(capacity):
    azure = FakeAzure(state="Paused")
    capacity(azure).pause()
    assert azure.calls == []


def test_a_failed_capacity_is_reported(capacity):
    with pytest.raises(RuntimeError, match="Failed"):
        capacity(FakeAzure(state="Failed")).scale("F4")


def test_pause_waits_until_azure_has_finished_resuming(capacity):
    """Azure refuses an action during another one, and giving up here would leave the capacity running."""
    azure = FakeAzure(state="Resuming")
    azure.next = ["Resuming", "Active"]
    client = capacity(azure)
    client.pause()
    assert client.status()["state"] == "Paused" and azure.calls == ["/suspend"]


@pytest.fixture
def paid_run(monkeypatch, tmp_path):
    """The experiment with everything around it replaced. Returns (run it, saved results)."""

    def run(asks, final_status):
        class Fake:
            def __enter__(self):
                return self

            def __exit__(self, *_):
                return None

            def __getattr__(self, name):
                return lambda *_: 1.0

        def ask(_query):
            if error := asks.pop(0):
                raise error

        monkeypatch.setattr(cli, "RESULTS", tmp_path)
        monkeypatch.setattr(cli, "entra_token", lambda *_: None)
        monkeypatch.setattr(cli, "Capacity", lambda *_: Fake())
        monkeypatch.setattr(cli, "Fabric", lambda *_: Fake())
        monkeypatch.setattr(cli.workload, "run", lambda *_: {"events_sent": 9})
        monkeypatch.setattr(cli.workload, "report_client", lambda *_: ask)
        monkeypatch.setattr(cli, "_pause_with_retry", lambda _: final_status)
        monkeypatch.setattr(cli.time, "sleep", lambda _: None)
        return cli.experiment(argparse.Namespace(sku="F2", workspace="ops-dev", minutes=5, allow_long=False))

    return run, lambda: [json.loads(p.read_text(encoding="utf-8")) for p in tmp_path.glob("*.json")]


def test_a_timeout_while_the_capacity_wakes_up_is_not_the_end(paid_run):
    run, results = paid_run
    run([None, httpx.ReadTimeout("waking up"), None], {"state": "Paused"})
    [result] = results()
    assert result["events_sent"] == 9 and "seconds_until_report_works" in result["pause"]


def test_measurements_survive_a_later_failure(paid_run):
    run, results = paid_run
    with pytest.raises(ZeroDivisionError):
        run([None, ZeroDivisionError()], {"state": "Paused"})
    assert results()[0]["events_sent"] == 9


def test_a_capacity_that_does_not_pause_fails_the_run(paid_run):
    with pytest.raises(RuntimeError, match="still be running"):
        paid_run[0]([None, None], None)


def test_experiment_always_pauses_when_scale_fails():
    calls = []

    class BoomCapacity:
        def __enter__(self):
            return self

        def __exit__(self, *_):
            return None

        def resume(self):
            calls.append("resume")

        def scale(self, _sku):
            calls.append("scale")
            raise RuntimeError("scale timed out")

        def pause(self):
            calls.append("pause")

        def status(self):
            return {"sku": "F2", "state": "Paused"}

    class DummyFabric:
        def __enter__(self):
            return self

        def __exit__(self, *_):
            return None

    with (
        patch.object(cli, "entra_token", return_value=lambda: "tok"),
        patch.object(cli, "Capacity", return_value=BoomCapacity()),
        patch.object(cli, "Fabric", return_value=DummyFabric()),
        pytest.raises(RuntimeError, match="scale timed out"),
    ):
        cli.experiment(argparse.Namespace(sku="F4", workspace="ops-dev", minutes=5, allow_long=False))
    assert calls == ["resume", "scale", "pause"]


def test_experiment_enforces_minutes_cap():
    with pytest.raises(ValueError, match="exceeds"):
        cli.experiment(argparse.Namespace(sku="F2", workspace="ops-dev", minutes=120, allow_long=False))


def test_pause_with_retry_recovers_and_warns_when_exhausted(capsys):
    attempts = 0

    class Flaky:
        def pause(self):
            nonlocal attempts
            attempts += 1
            if attempts < 2:
                raise RuntimeError("503")

        def status(self):
            return {"sku": "F2", "state": "Paused"}

    assert cli._pause_with_retry(Flaky(), attempts=3, sleep=lambda _: None) == {"sku": "F2", "state": "Paused"}
    assert attempts == 2

    class Dead:
        def pause(self):
            raise RuntimeError("unreachable")

    assert cli._pause_with_retry(Dead(), attempts=2, sleep=lambda _: None) is None
    assert "CHECK THE AZURE PORTAL" in capsys.readouterr().err


def test_event_delays_handles_zero_events():
    assert workload._event_delays([]) == (0, {"p50": None, "p95": None})
    assert workload._event_delays([{"events": 0, "p50": None, "p95": None}]) == (0, {"p50": None, "p95": None})
    assert workload._event_delays([{"events": 12, "p50": 1.234, "p95": 4.567}]) == (12, {"p50": 1.23, "p95": 4.57})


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

    # A later run that stopped early must not replace a complete one.
    cli.save(run | {"pause": {"seconds_to_pause": 7}}, "F2", tmp_path / "F2_20270103T100000.json")
    cli.save(run | {"gold_refresh_seconds": 99}, "F2", tmp_path / "F2_20270104T100000.json")
    cli.report(None)
    text = page.read_text(encoding="utf-8")
    assert "| Gold refresh | 3 s |" in text and "| Seconds to pause | not measured |" not in text
