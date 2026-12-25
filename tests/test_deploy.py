"""The deployment client against a fake Fabric: order of calls, waiting, and refusing to continue."""

import argparse
import email.utils
import json
import re
from datetime import UTC, datetime, timedelta
from unittest.mock import patch

import httpx
import pytest

from deploy import cli
from deploy.fabric import URL, Fabric, FabricError, _append_path, _retry_after


class FakeFabric:
    """Answers from a table of (method, path) -> list of (status, headers, body), and records the calls."""

    def __init__(self, answers):
        self.answers, self.calls, self.slept = answers, [], []

    def handle(self, request):
        path = str(request.url).removeprefix(URL + "/")
        body = json.loads(request.content) if request.content else None
        self.calls.append((request.method, path, body))
        entry = self.answers[request.method, path]
        if callable(entry):
            return entry(request)
        queue = entry
        status, headers, answer = queue.pop(0) if len(queue) > 1 else queue[0]
        return httpx.Response(status, headers=headers, json=answer)

    def client(self):
        return Fabric(lambda: "token", httpx.MockTransport(self.handle), self.slept.append)

    def posts(self):
        return [(path, body) for method, path, body in self.calls if method == "POST"]

    def patches(self):
        return [(path, body) for method, path, body in self.calls if method == "PATCH"]


def ok(body):
    return [(200, {}, body)]


def accepted(location):
    return [(202, {"Location": f"{URL}/{location}", "Retry-After": "5"}, None)]


WORKSPACES = ok({"value": [{"id": f"w-{s}", "displayName": f"ops-{s}"} for s in cli.STAGES]})
NOTEBOOKS = ("nb_silver", "nb_gold", "nb_checks", "nb_model_checks")


def vl_answers(stage):
    return {
        ("GET", f"workspaces/w-{stage}/items?type=VariableLibrary"): ok(
            {"value": [{"id": f"vl-{stage}", "displayName": "vl_ops"}]}
        ),
        ("PATCH", f"workspaces/w-{stage}/VariableLibraries/vl-{stage}"): ok({}),
    }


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
    } | vl_answers(stage)
    for name, status in zip(NOTEBOOKS, statuses, strict=True):
        path = f"workspaces/w-{stage}/notebooks/{name}/jobs/execute/instances?beta=false"
        answers["POST", path] = accepted(f"jobs/{name}")
        answers["GET", f"jobs/{name}"] = ok({"status": status, "failureReason": None})
    return answers


def promote(fake, to="test", **more):
    options = {"to": to, "note": "PR 12", "manifest": None, "skip_checks": False} | more
    cli.promote(fake.client(), argparse.Namespace(**options))


def test_promotion_deploys_activates_variables_then_runs_checks():
    fake = FakeFabric(pipeline_answers("test"))
    promote(fake)
    deploy, *jobs = fake.posts()
    assert deploy[1] == {"sourceStageId": "s-dev", "targetStageId": "s-test", "note": "PR 12"}
    assert [path.split("/")[3] for path, _ in jobs] == list(NOTEBOOKS)
    assert fake.patches() == [
        ("workspaces/w-test/VariableLibraries/vl-test", {"properties": {"activeValueSetName": "test"}})
    ]
    # Variable library activation must happen before the first notebook executes.
    patch_idx = next(i for i, (m, _, _) in enumerate(fake.calls) if m == "PATCH")
    first_nb_idx = next(i for i, (m, p, _) in enumerate(fake.calls) if m == "POST" and "/notebooks/" in p)
    assert patch_idx < first_nb_idx


def test_prod_receives_what_was_tested_not_dev():
    fake = FakeFabric(pipeline_answers("prod"))
    promote(fake, "prod")
    assert fake.posts()[0][1]["sourceStageId"] == "s-test"
    assert fake.patches() == [
        ("workspaces/w-prod/VariableLibraries/vl-prod", {"properties": {"activeValueSetName": "prod"}})
    ]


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
    assert fake.patches() == []


def test_the_manifest_reaches_the_checks(tmp_path):
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"batch": {"orders": 5}, "events": {"payment_attempts": 6}}))
    fake = FakeFabric(pipeline_answers("test"))
    promote(fake, manifest=str(manifest))
    sent = {path.split("/")[3]: body for path, body in fake.posts()[1:]}
    checks = {p["name"]: p["value"] for p in sent["nb_checks"]["parameters"]}
    assert json.loads(checks["expected"]) == {"orders": 5, "payment_attempts": 6}
    assert checks["check_freshness"] is False


def test_overlapping_manifest_keys_are_rejected(tmp_path):
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"batch": {"orders": 5}, "events": {"orders": 6}}))
    with pytest.raises(FabricError, match="share keys"):
        cli._expected_from_manifest(str(manifest))


SHA_A, SHA_B, SHA_C = "a" * 64, "b" * 64, "c" * 64


def git_answers(changes=(), head=SHA_A, remote=SHA_B):
    status = {"workspaceHead": head, "remoteCommitHash": remote, "changes": list(changes)}
    return {
        ("GET", "workspaces"): WORKSPACES,
        ("GET", "workspaces/w-dev/git/status"): ok(status),
        ("POST", "workspaces/w-dev/git/updateFromGit"): ok(None),
    } | vl_answers("dev")


def sync(fake, commit=None):
    cli.sync(fake.client(), argparse.Namespace(commit=commit))


def test_sync_updates_dev_to_the_merged_commit_and_activates_variables():
    incoming = {"itemMetadata": {"displayName": "nb_gold"}, "remoteChange": "Modified", "workspaceChange": "None"}
    fake = FakeFabric(git_answers([incoming]))
    sync(fake, SHA_B)
    [(_, body)] = fake.posts()
    assert (body["workspaceHead"], body["remoteCommitHash"]) == (SHA_A, SHA_B)
    assert fake.patches() == [
        ("workspaces/w-dev/VariableLibraries/vl-dev", {"properties": {"activeValueSetName": "dev"}})
    ]


def test_sync_does_nothing_when_up_to_date():
    fake = FakeFabric(git_answers(head=SHA_B))
    sync(fake)
    assert fake.posts() == []
    assert fake.patches() == [
        ("workspaces/w-dev/VariableLibraries/vl-dev", {"properties": {"activeValueSetName": "dev"}})
    ]


def test_sync_never_overwrites_uncommitted_work():
    change = {"itemMetadata": {"displayName": "sm_operations"}, "workspaceChange": "Modified"}
    fake = FakeFabric(git_answers([change]))
    with pytest.raises(FabricError, match="sm_operations"):
        sync(fake)
    assert fake.posts() == []


def test_sync_refuses_another_commit():
    fake = FakeFabric(git_answers())
    with pytest.raises(FabricError, match="not at the merged commit"):
        sync(fake, SHA_C)


def test_sync_async_git_status_appends_result_preserving_query():
    status = {"workspaceHead": SHA_A, "remoteCommitHash": SHA_B, "changes": []}
    answers = {
        ("GET", "workspaces"): WORKSPACES,
        ("GET", "workspaces/w-dev/git/status"): accepted("operations/git1?api-version=1"),
        ("GET", "operations/git1?api-version=1"): ok({"status": "Succeeded"}),
        ("GET", "operations/git1/result?api-version=1"): ok(status),
        ("POST", "workspaces/w-dev/git/updateFromGit"): ok(None),
    } | vl_answers("dev")
    fake = FakeFabric(answers)
    sync(fake, SHA_B)
    assert fake.posts()[0][1]["remoteCommitHash"] == SHA_B


def test_sync_async_git_status_failure_raises_without_reading_result():
    answers = {
        ("GET", "workspaces"): WORKSPACES,
        ("GET", "workspaces/w-dev/git/status"): accepted("operations/git1"),
        ("GET", "operations/git1"): ok({"status": "Failed", "error": {"message": "sha256 unsupported"}}),
    }
    fake = FakeFabric(answers)
    with pytest.raises(FabricError, match="sha256 unsupported"):
        sync(fake)
    assert not any(p.endswith("/result") for _, p, _ in fake.calls)


def test_set_active_value_set_fails_when_missing():
    fake = FakeFabric({("GET", "workspaces/w-dev/items?type=VariableLibrary"): ok({"value": []})})
    with pytest.raises(FabricError, match="vl_ops"):
        fake.client().set_active_value_set("w-dev", value_set="dev")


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


def test_the_client_follows_continuation_token_and_retries_503():
    fake = FakeFabric(
        {
            ("GET", "workspaces"): [
                (503, {}, None),
                (200, {}, {"value": [{"id": 1}], "continuationToken": "tok1"}),
            ],
            ("GET", "workspaces?continuationToken=tok1"): ok({"value": [{"id": 2}]}),
        }
    )
    assert [w["id"] for w in fake.client().pages("workspaces")] == [1, 2]
    assert fake.slept == [1]


def test_the_client_stops_retrying_after_six_429s_without_trailing_sleep():
    fake = FakeFabric({("GET", "workspaces"): [(429, {"Retry-After": "3"}, None)]})
    with pytest.raises(FabricError, match="429"):
        fake.client().call("GET", "workspaces")
    assert len(fake.calls) == 6
    assert fake.slept == [3, 3, 3, 3, 3]


def test_the_client_retries_transport_error():
    seen = 0

    def handle(_request):
        nonlocal seen
        seen += 1
        if seen == 1:
            raise httpx.ConnectError("boom")
        return httpx.Response(200, json={"value": []})

    slept = []
    client = Fabric(lambda: "token", httpx.MockTransport(handle), slept.append)
    assert client.pages("workspaces") == []
    assert slept == [1]


@pytest.mark.parametrize(
    ("method", "failure", "tries"),
    [
        ("POST", httpx.ReadTimeout("slow"), 1),  # Fabric may have started the deployment
        ("POST", 502, 1),
        ("POST", httpx.ConnectError("no route"), 6),  # it never arrived
        ("POST", 503, 6),
        ("GET", httpx.ReadTimeout("slow"), 6),
        ("GET", 502, 6),
    ],
)
def test_only_calls_that_cannot_run_twice_are_repeated(method, failure, tries):
    seen = []

    def handle(request):
        seen.append(request)
        if isinstance(failure, Exception):
            raise failure
        return httpx.Response(failure)

    client = Fabric(lambda: "token", httpx.MockTransport(handle), lambda _: None)
    with pytest.raises(FabricError):
        client.call(method, "deploymentPipelines/p/deploy")
    assert len(seen) == tries


def test_the_client_follows_an_operation_to_its_regional_host():
    url = "https://wabi-us-east2-b-primary-redirect.analysis.windows.net/v1/operations/1"
    fake = FakeFabric(
        {("POST", "x/deploy"): [(202, {"Location": url}, None)], ("GET", url): ok({"status": "Succeeded"})}
    )
    fake.client().operation("x/deploy")
    assert [c[0] for c in fake.calls] == ["POST", "GET"]


@pytest.mark.parametrize("host", ["analysis.windows.net.evil.example", "evilanalysis.windows.net", "example.com"])
def test_lookalike_hosts_never_get_the_token(host):
    with pytest.raises(FabricError, match="untrusted URL"):
        FakeFabric({}).client().call("GET", f"https://{host}/v1/operations/1")


def test_create_pipeline_continues_after_a_failure():
    """The first run created the pipeline and assigned dev, then stopped."""
    stages = [{"id": f"s-{s}", "displayName": s} for s in cli.STAGES]
    stages[0]["workspaceId"] = "w-dev"
    fake = FakeFabric(
        {
            ("GET", "workspaces"): WORKSPACES,
            ("GET", "deploymentPipelines"): ok({"value": [{"id": "p", "displayName": cli.PIPELINE}]}),
            ("GET", "deploymentPipelines/p/stages"): ok({"value": stages}),
            ("POST", "deploymentPipelines/p/stages/s-test/assignWorkspace"): ok(None),
            ("POST", "deploymentPipelines/p/stages/s-prod/assignWorkspace"): ok(None),
        }
    )
    cli.create_pipeline(fake.client(), None)
    assert [body for _, body in fake.posts()] == [{"workspaceId": "w-test"}, {"workspaceId": "w-prod"}]


def test_create_pipeline_names_the_wrong_stages():
    fake = FakeFabric(
        {
            ("GET", "workspaces"): WORKSPACES,
            ("GET", "deploymentPipelines"): ok({"value": [{"id": "p", "displayName": cli.PIPELINE}]}),
            ("GET", "deploymentPipelines/p/stages"): ok({"value": [{"id": "1", "displayName": "Development"}]}),
        }
    )
    with pytest.raises(FabricError, match="Development"):
        cli.create_pipeline(fake.client(), None)
    assert fake.posts() == []


def test_promotion_names_a_missing_stage():
    answers = pipeline_answers("test")
    answers["GET", "deploymentPipelines/p/stages"] = ok({"value": [{"id": "1", "displayName": "Development"}]})
    with pytest.raises(FabricError, match="no stage called"):
        promote(FakeFabric(answers))


@pytest.fixture
def checkout(monkeypatch, tmp_path):
    """A repository with one rule. The real parameter.yml will not keep its placeholders."""

    def write(value, item_text):
        (tmp_path / "deploy").mkdir(exist_ok=True)
        (tmp_path / "fabric").mkdir(exist_ok=True)
        rule = {"find_value": "REPLACE-ACCOUNT", "replace_value": {"prod": value}, "file_path": "shortcuts.json"}
        (tmp_path / "deploy/parameter.yml").write_text(json.dumps({"find_replace": [rule]}), encoding="utf-8")
        (tmp_path / "fabric/shortcuts.json").write_text(item_text, encoding="utf-8")
        monkeypatch.setattr(cli, "ROOT", tmp_path)

    return write


def test_release_refuses_a_rule_that_would_change_nothing(checkout):
    """Somebody put dev's account into the item file, so prod would silently get dev's account."""
    checkout("prodaccount", "devaccount")
    fake = FakeFabric({})
    with pytest.raises(FabricError, match="REPLACE-ACCOUNT in fabric/shortcuts.json"):
        cli.release(fake.client(), argparse.Namespace(stage="prod", allow_dirty=True))
    assert fake.calls == []


def test_every_literal_rule_finds_its_text():
    yaml = pytest.importorskip("yaml")
    rules = yaml.safe_load((cli.ROOT / "deploy/parameter.yml").read_text(encoding="utf-8"))["find_replace"]
    cli._refuse_rules_without_a_match(rules)


def test_release_refuses_placeholders_and_uncommitted_changes(monkeypatch, checkout):
    checkout("REPLACE-ACCOUNT", "REPLACE-ACCOUNT")
    fake = FakeFabric({})
    with pytest.raises(FabricError, match="REPLACE-ACCOUNT"):
        cli.release(fake.client(), argparse.Namespace(stage="prod", allow_dirty=True))
    done = argparse.Namespace(stdout=" M fabric/nb_gold.Notebook/notebook-content.py\n")
    monkeypatch.setattr(cli.subprocess, "run", lambda *_, **__: done)
    with pytest.raises(FabricError, match="nb_gold"):
        cli.release(fake.client(), argparse.Namespace(stage="prod", allow_dirty=False))
    assert fake.calls == []


def test_the_client_refuses_untrusted_redirect_host():
    fake = FakeFabric({})
    with pytest.raises(FabricError, match="untrusted URL"):
        fake.client().call("GET", "https://evil.example.com/steal")


def test_job_handles_direct_200_and_missing_location_on_202():
    fake_200 = FakeFabric({("POST", "job/run"): ok({"status": "Completed"})})
    assert fake_200.client().job("job/run")["status"] == "Completed"

    fake_202 = FakeFabric({("POST", "job/run"): [(202, {}, None)]})
    with pytest.raises(FabricError, match="missing Location"):
        fake_202.client().job("job/run")


def test_retry_after_handles_http_date_and_clamping():
    future = email.utils.format_datetime(datetime.now(UTC) + timedelta(seconds=12), usegmt=True)
    assert 1 <= _retry_after(future, default=10, cap=60) <= 13
    assert _retry_after("0", default=10, cap=60) == 1
    assert _retry_after("999", default=10, cap=60) == 60
    assert _retry_after("not-a-date", default=10, cap=60) == 10
    assert _append_path("https://api.fabric.microsoft.com/v1/op?x=1", "result") == (
        "https://api.fabric.microsoft.com/v1/op/result?x=1"
    )


def test_release_bootstraps_shortcuts_on_second_pass_when_kql_db_missing(capsys):
    fake = FakeFabric(
        {
            ("GET", "workspaces"): WORKSPACES,
            ("GET", "workspaces/w-dev/items?type=KQLDatabase"): ok({"value": []}),
            ("GET", "workspaces/w-dev/items"): ok(
                {
                    "value": [
                        {"type": "Reflex", "displayName": "act_old"},
                        {"type": "Reflex", "displayName": "act_operations"},
                        {"type": "SQLEndpoint", "displayName": "lh_core"},
                    ]
                }
            ),
        }
    )
    passes = []
    with (
        patch("azure.identity.DefaultAzureCredential"),
        patch("fabric_cicd.FabricWorkspace"),
        patch.object(cli, "_refuse_placeholders"),
        patch.object(
            cli, "_publish_items", side_effect=lambda _t, *, publish_shortcuts: passes.append(publish_shortcuts)
        ),
    ):
        cli.release(fake.client(), argparse.Namespace(stage="dev", allow_dirty=True))
    assert passes == [False, True]
    assert "still in ops-dev: act_old.Reflex. Delete" in capsys.readouterr().out


def test_release_runs_single_pass_when_kql_db_exists():
    fake = FakeFabric(
        {
            ("GET", "workspaces"): WORKSPACES,
            ("GET", "workspaces/w-prod/items?type=KQLDatabase"): ok(
                {"value": [{"id": "db-1", "displayName": "eh_ops"}]}
            ),
            ("GET", "workspaces/w-prod/items"): ok({"value": []}),
        }
    )
    passes = []
    with (
        patch("azure.identity.DefaultAzureCredential"),
        patch("fabric_cicd.FabricWorkspace"),
        patch.object(cli, "_refuse_placeholders"),
        patch.object(
            cli, "_publish_items", side_effect=lambda _t, *, publish_shortcuts: passes.append(publish_shortcuts)
        ),
    ):
        cli.release(fake.client(), argparse.Namespace(stage="prod", allow_dirty=True))
    assert passes == [True]


@pytest.mark.parametrize("stage", ["dev", "test", "prod"])
def test_the_fabric_cicd_parameters_are_valid_and_match_the_model(stage):
    pytest.importorskip("fabric_cicd")
    import yaml
    from fabric_cicd._parameter._utils import validate_parameter_file
    from fabric_cicd.fabric_workspace import FabricWorkspace

    path = cli.ROOT / "deploy" / "parameter.yml"
    assert validate_parameter_file(
        str(cli.ROOT / "fabric"),
        ["SemanticModel", "Lakehouse", "Reflex"],
        stage,
        parameter_file_path=str(path),
    )
    expressions = cli.ROOT / "fabric/sm_operations.SemanticModel/definition/expressions.tmdl"
    text = expressions.read_text(encoding="utf-8")
    all_rules = yaml.safe_load(path.read_text(encoding="utf-8"))["find_replace"]
    rules = [r for r in all_rules if r.get("item_type") == "SemanticModel"]
    found = {re.search(r["find_value"], text)[0].split()[1] for r in rules}
    assert found == set(re.findall(r"^expression (\w+) = \"", text, re.M))

    # Exercise actual replacement logic (not just schema validation) with fake resolved workspace/item values.
    ws = object.__new__(FabricWorkspace)
    ws.workspace_id = "11111111-aaaa-bbbb-cccc-222222222222"
    ws.repository_directory = cli.ROOT / "fabric"
    ws.environment = stage
    ws.bulk_publish_enabled = False
    ws.environment_parameter = {"find_replace": rules}
    ws.workspace_items = {
        "Lakehouse": {"lh_core": {"id": "lh-guid-123"}},
        "Eventhouse": {"eh_ops": {"queryserviceuri": "https://eh.kusto.fabric.microsoft.com"}},
    }
    ws._refresh_deployed_items = lambda: None
    file_obj = type("F", (), {"contents": text, "file_path": expressions})()
    item_obj = type("I", (), {"type": "SemanticModel", "name": "sm_operations"})()
    replaced = ws._replace_parameters(file_obj, item_obj)
    assert f'expression WorkspaceId = "{ws.workspace_id}"' in replaced
    assert 'expression LakehouseId = "lh-guid-123"' in replaced
    assert 'expression EventhouseUri = "https://eh.kusto.fabric.microsoft.com"' in replaced
