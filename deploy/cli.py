"""opsdeploy: moves a merged change from dev to test to prod, and checks each stage."""

import argparse
import json
from pathlib import Path

import httpx

from deploy.fabric import Fabric, FabricError, _append_path, entra_token

ROOT = Path(__file__).parents[1]
PIPELINE = "ops-pipeline"
STAGES = {"dev": "ops-dev", "test": "ops-test", "prod": "ops-prod"}
PREVIOUS = {"test": "dev", "prod": "test"}


def create_pipeline(fabric: Fabric, args) -> None:
    """Creates the deployment pipeline and assigns the three existing workspaces. Run once."""
    stages = [{"displayName": s, "isPublic": s == "prod"} for s in STAGES]
    pipeline = fabric.call("POST", "deploymentPipelines", {"displayName": PIPELINE, "stages": stages}).json()
    for stage in pipeline["stages"]:
        workspace = fabric.workspace(STAGES[stage["displayName"]])
        path = f"deploymentPipelines/{pipeline['id']}/stages/{stage['id']}/assignWorkspace"
        fabric.call("POST", path, {"workspaceId": workspace})
    print(f"created {PIPELINE}; add the deployment rules listed in docs/promotion.md before the second deployment")


def sync(fabric: Fabric, args) -> None:
    """Updates ops-dev from Git. Stops if someone has uncommitted changes there."""
    workspace = fabric.workspace(STAGES["dev"])
    git = f"workspaces/{workspace}/git"
    answer = fabric.call("GET", f"{git}/status")
    if answer.status_code == 202:
        state = fabric._poll(answer, minutes=10)
        if state["status"] != "Succeeded":
            raise FabricError(f"{git}/status: {state}")
        answer = fabric.call("GET", _append_path(answer.headers["Location"], "result"))
    status = fabric._json(answer, f"{git}/status")
    unsaved = [
        c["itemMetadata"]["displayName"] for c in status["changes"] if c.get("workspaceChange") not in (None, "None")
    ]
    if unsaved:
        raise FabricError(f"commit or undo these changes in ops-dev first: {sorted(unsaved)}")
    if args.commit and status["remoteCommitHash"] != args.commit:
        raise FabricError(f"Git is at {status['remoteCommitHash']}, not at the merged commit {args.commit}")
    if status["workspaceHead"] == status["remoteCommitHash"]:
        fabric.set_active_value_set(workspace, value_set="dev")
        print("ops-dev is up to date")
        return
    body = {"workspaceHead": status["workspaceHead"], "remoteCommitHash": status["remoteCommitHash"]}
    fabric.operation(f"{git}/updateFromGit", body | {"options": {"allowOverrideItems": True}})
    fabric.set_active_value_set(workspace, value_set="dev")
    print(f"ops-dev is at {status['remoteCommitHash'][:9]}")


def promote(fabric: Fabric, args) -> None:
    """Deploys the previous stage to `test` or `prod` through the deployment pipeline."""
    pipelines = fabric.pages("deploymentPipelines")
    pipeline = fabric._id(pipelines, PIPELINE, "deployment pipeline")
    stages = {s["displayName"]: s["id"] for s in fabric.pages(f"deploymentPipelines/{pipeline}/stages")}
    body = {"sourceStageId": stages[PREVIOUS[args.to]], "targetStageId": stages[args.to], "note": args.note[:1024]}
    fabric.operation(f"deploymentPipelines/{pipeline}/deploy", body)
    target_workspace = fabric.workspace(STAGES[args.to])
    fabric.set_active_value_set(target_workspace, value_set=args.to)
    print(f"deployed {PREVIOUS[args.to]} to {args.to}")
    if not args.skip_checks:
        check(fabric, argparse.Namespace(stage=args.to, manifest=args.manifest))


def _expected_from_manifest(manifest_path: str) -> str:
    manifest = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
    batch, events = manifest["batch"], manifest["events"]
    overlap = sorted(set(batch) & set(events))
    if overlap:
        raise FabricError(f"manifest batch and events share keys: {overlap}")
    return json.dumps(batch | events)


def check(fabric: Fabric, args) -> None:
    """Applies the lake view definitions, then runs the data tests and the model tests in a stage.

    A deployment copies notebooks, not tables. Running nb_silver and nb_gold is what changes the tables.
    """
    workspace = fabric.workspace(STAGES[args.stage])
    checks: dict = {}
    # Without this flag a notebook started by a job ignores %pip.
    model_checks: dict = {"_inlineInstallationEnabled": True}
    if args.manifest:
        expected = _expected_from_manifest(args.manifest)
        # The demo history has fixed dates, so its age says nothing.
        checks = {"expected": expected, "check_freshness": False}
        model_checks["expected"] = expected
    for notebook, parameters in (
        ("nb_silver", {}),
        ("nb_gold", {}),
        ("nb_checks", checks),
        ("nb_model_checks", model_checks),
    ):
        fabric.run_notebook(workspace, notebook, **parameters)
        print(f"{args.stage}: {notebook} completed")


def _publish_items(target, *, publish_shortcuts: bool) -> None:
    from fabric_cicd import append_feature_flag, is_env_flag_enabled, publish_all_items, remove_feature_flag

    flag = "enable_shortcut_publish"
    if publish_shortcuts:
        append_feature_flag(flag)
    elif is_env_flag_enabled(flag):
        remove_feature_flag(flag)
    publish_all_items(target)


def _has_kql_database(fabric: Fabric, workspace: str, name: str = "eh_ops") -> bool:
    items = fabric.pages(f"workspaces/{workspace}/items?type=KQLDatabase")
    return any(item["displayName"] == name for item in items)


def release(fabric: Fabric, args) -> None:
    """The alternative to `promote`: publishes this checkout with fabric-cicd. See docs/promotion.md."""
    from azure.identity import DefaultAzureCredential
    from fabric_cicd import FabricWorkspace

    workspace = fabric.workspace(STAGES[args.stage])
    target = FabricWorkspace(
        workspace_id=workspace,
        environment=args.stage,
        repository_directory=str(ROOT / "fabric"),
        parameter_file_path=str(ROOT / "deploy" / "parameter.yml"),
        token_credential=DefaultAzureCredential(),
    )
    # In fabric-cicd 1.6.0, Lakehouse shortcuts publish before Eventhouse/KQLDatabase exist.
    # On a fresh workspace, bootstrap items first and publish shortcuts on a second pass.
    if not _has_kql_database(fabric, workspace):
        _publish_items(target, publish_shortcuts=False)
    _publish_items(target, publish_shortcuts=True)


def main() -> None:
    p = argparse.ArgumentParser(prog="opsdeploy", description=__doc__)
    sub = p.add_subparsers(required=True)

    sub.add_parser("create-pipeline", help=create_pipeline.__doc__).set_defaults(run=create_pipeline)

    s = sub.add_parser("sync", help=sync.__doc__)
    s.add_argument("--commit", help="fail unless Git is at this full commit hash")
    s.set_defaults(run=sync)

    m = sub.add_parser("promote", help=promote.__doc__)
    m.add_argument("--to", choices=list(PREVIOUS), required=True)
    m.add_argument("--note", default="")
    m.add_argument("--manifest", help="manifest.json of the loaded history, to compare totals")
    m.add_argument("--skip-checks", action="store_true")
    m.set_defaults(run=promote)

    c = sub.add_parser("check", help="applies lake view definitions and runs data and model tests in a stage")
    c.add_argument("--stage", choices=list(STAGES), required=True)
    c.add_argument("--manifest", help="manifest.json of the loaded history, to compare totals")
    c.set_defaults(run=check)

    r = sub.add_parser("release", help=release.__doc__)
    r.add_argument("--stage", choices=list(STAGES), required=True)
    r.set_defaults(run=release)

    args = p.parse_args()
    try:
        with Fabric(entra_token()) as fabric:
            args.run(fabric, args)
    except (FabricError, httpx.HTTPError) as error:
        raise SystemExit(f"opsdeploy: {error}") from error


if __name__ == "__main__":
    main()
