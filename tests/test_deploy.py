"""The deployment client against a fake Fabric: order of calls, waiting, and refusing to continue."""

import argparse
import json
import re

import httpx
import pytest

from deploy import cli
from deploy.fabric import URL, Fabric, FabricError


class FakeFabric:
    """Answers from a table of (method, path) -> list of (status, headers, body), and records the calls."""

    def __init__(self, answers):
        self.answers, self.calls, self.slept = answers, [], []

    def handle(self, request):
        path = str(request.url).removeprefix(URL + "/")
        body = json.loads(request.content) if request.content else None
        self.calls.append((request.method, path, body))
        queue = self.answers[request.method, path]
        status, headers, answer = queue.pop(0) if len(queue) > 1 else queue[0]
        return httpx.Response(status, headers=headers, json=answer)

    def client(self):
        return Fabric(lambda: "token", httpx.MockTransport(self.handle), self.slept.append)

    def posts(self):
        return [(path, body) for method, path, body in self.calls if method == "POST"]


def ok(body):
    return [(200, {}, body)]


def accepted(location):
    return [(202, {"Location": f"{URL}/{location}", "Retry-After": "5"}, None)]


WORKSPACES = ok({"value": [{"id": f"w-{s}", "displayName": f"ops-{s}"} for s in cli.STAGES]})
NOTEBOOKS = ("nb_silver", "nb_gold", "nb_checks", "nb_model_checks")


def pipeline_answers(stage, statuses=("Completed",) * 4):
    answers = {
        ("GET", "workspaces"): WORKSPACES,
        ("GET", "deploymentPipelines"): ok({"value": [{"id": "p", "displayName": cli.PIPELINE}]}),
        ("GET", "deploymentPipelines/p/stages"): ok(
            {"value": [{"id": f"s-{s}", "displayName": s} for s in cli.STAGES]}
        ),
        ("POST", "deploymentPipelines/p/deploy"): accepted("operations/1"),
        ("GET", "operations/1"): [(200, {}, {"status": "Running"}), (200, {}, {"status": "Succeeded"})],
        ("GET", f"workspaces/w-{stage}/items?type=Notebook"): ok(
            {"value": [{"id": n, "displayName": n} for n in NOTEBOOKS]}
        ),
    }
    for name, status in zip(NOTEBOOKS, statuses, strict=True):
        path = f"workspaces/w-{stage}/notebooks/{name}/jobs/execute/instances?beta=false"
        answers["POST", path] = accepted(f"jobs/{name}")
        answers["GET", f"jobs/{name}"] = ok({"status": status, "failureReason": None})
    return answers


def promote(fake, to="test", **more):
    options = {"to": to, "note": "PR 12", "manifest": None, "skip_checks": False} | more
    cli.promote(fake.client(), argparse.Namespace(**options))


def test_promotion_deploys_then_applies_definitions_then_tests():
    fake = FakeFabric(pipeline_answers("test"))
    promote(fake)
    deploy, *jobs = fake.posts()
    assert deploy[1] == {"sourceStageId": "s-dev", "targetStageId": "s-test", "note": "PR 12"}
    assert [path.split("/")[3] for path, _ in jobs] == list(NOTEBOOKS)


def test_prod_receives_what_was_tested_not_dev():
    fake = FakeFabric(pipeline_answers("prod"))
    promote(fake, "prod")
    assert fake.posts()[0][1]["sourceStageId"] == "s-test"


@pytest.mark.parametrize("status", ["Failed", "Cancelled", "Deduped"])
def test_a_failed_check_stops_the_promotion(status):
    fake = FakeFabric(pipeline_answers("test", ("Completed", "Completed", status, "Completed")))
    with pytest.raises(FabricError, match=status):
        promote(fake)
    assert not any("nb_model_checks" in path for path, _ in fake.posts())


def test_a_failed_deployment_runs_nothing():
    answers = pipeline_answers("test")
    answers["GET", "operations/1"] = ok({"status": "Failed", "error": {"message": "rule is broken"}})
    fake = FakeFabric(answers)
    with pytest.raises(FabricError, match="rule is broken"):
        promote(fake)
    assert len(fake.posts()) == 1


def test_the_manifest_reaches_the_checks(tmp_path):
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"batch": {"orders": 5}, "events": {"payment_attempts": 6}}))
    fake = FakeFabric(pipeline_answers("test"))
    promote(fake, manifest=str(manifest))
    sent = {path.split("/")[3]: body for path, body in fake.posts()[1:]}
    checks = {p["name"]: p["value"] for p in sent["nb_checks"]["parameters"]}
    assert json.loads(checks["expected"]) == {"orders": 5, "payment_attempts": 6}
    assert checks["check_freshness"] is False


def git_answers(changes=(), head="a" * 40, remote="b" * 40):
    status = {"workspaceHead": head, "remoteCommitHash": remote, "changes": list(changes)}
    return {
        ("GET", "workspaces"): WORKSPACES,
        ("GET", "workspaces/w-dev/git/status"): ok(status),
        ("POST", "workspaces/w-dev/git/updateFromGit"): ok(None),
    }


def sync(fake, commit=None):
    cli.sync(fake.client(), argparse.Namespace(commit=commit))


def test_sync_updates_dev_to_the_merged_commit():
    incoming = {"itemMetadata": {"displayName": "nb_gold"}, "remoteChange": "Modified", "workspaceChange": "None"}
    fake = FakeFabric(git_answers([incoming]))
    sync(fake, "b" * 40)
    [(_, body)] = fake.posts()
    assert (body["workspaceHead"], body["remoteCommitHash"]) == ("a" * 40, "b" * 40)


def test_sync_does_nothing_when_up_to_date():
    fake = FakeFabric(git_answers(head="b" * 40))
    sync(fake)
    assert fake.posts() == []


def test_sync_never_overwrites_uncommitted_work():
    change = {"itemMetadata": {"displayName": "sm_operations"}, "workspaceChange": "Modified"}
    fake = FakeFabric(git_answers([change]))
    with pytest.raises(FabricError, match="sm_operations"):
        sync(fake)
    assert fake.posts() == []


def test_sync_refuses_another_commit():
    fake = FakeFabric(git_answers())
    with pytest.raises(FabricError, match="not at the merged commit"):
        sync(fake, "c" * 40)


def test_the_client_waits_when_throttled_and_follows_pages():
    fake = FakeFabric(
        {
            ("GET", "workspaces"): [
                (429, {"Retry-After": "7"}, None),
                (200, {}, {"value": [{"id": 1}], "continuationUri": f"{URL}/workspaces?page=2"}),
            ],
            ("GET", "workspaces?page=2"): ok({"value": [{"id": 2}]}),
        }
    )
    assert [w["id"] for w in fake.client().pages("workspaces")] == [1, 2]
    assert fake.slept == [7]


@pytest.mark.parametrize("stage", ["test", "prod"])
def test_the_fabric_cicd_parameters_are_valid_and_match_the_model(stage):
    pytest.importorskip("fabric_cicd")
    import yaml
    from fabric_cicd._parameter._utils import validate_parameter_file

    path = cli.ROOT / "deploy" / "parameter.yml"
    assert validate_parameter_file(str(cli.ROOT / "fabric"), ["SemanticModel"], stage, parameter_file_path=str(path))
    expressions = cli.ROOT / "fabric/sm_operations.SemanticModel/definition/expressions.tmdl"
    text = expressions.read_text(encoding="utf-8")
    rules = yaml.safe_load(path.read_text(encoding="utf-8"))["find_replace"]
    found = {re.search(r["find_value"], text)[0].split()[1] for r in rules}
    assert found == set(re.findall(r"^expression (\w+) = \"", text, re.M))
