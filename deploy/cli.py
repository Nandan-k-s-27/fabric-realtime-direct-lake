"""opsdeploy: moves a merged change from dev to test to prod, and checks each stage."""

import argparse
import json
import re
import subprocess
from pathlib import Path

import httpx

from deploy.fabric import Fabric, FabricError, _append_path, entra_token

ROOT = Path(__file__).parents[1]
PIPELINE = "ops-pipeline"
STAGES = {"dev": "ops-dev", "test": "ops-test", "prod": "ops-prod"}
PREVIOUS = {"test": "dev", "prod": "test"}
# Values that ship with the repository and mean "not configured yet".
PLACEHOLDER = re.compile(r"REPLACE-ACCOUNT|11111111-1111-1111-1111-111111111111|ops-alerts@example\.com|replace-me\.")


def _refuse_placeholders(texts: dict[str, str]) -> None:
    """A deployment with placeholders succeeds, and then alerts nobody and reads no files."""
    found = [f"{name}: {', '.join(sorted(set(PLACEHOLDER.findall(text))))}" for name, text in texts.items()]
    if found := [f for f in found if not f.endswith(": ")]:
        raise FabricError("replace the placeholders first (docs/runbook.md, step 5): " + "; ".join(found))


def _refuse_rules_without_a_match(rules: list[dict]) -> None:
    """fabric-cicd skips a rule that finds nothing. The stage would then get the values of the item file: dev's."""
    missing = [
        f"{rule['find_value']} in fabric/{rule['file_path']}"
        for rule in rules
        if rule.get("file_path") and not rule.get("is_regex")
        if rule["find_value"] not in (ROOT / "fabric" / rule["file_path"]).read_text(encoding="utf-8")
    ]
    if missing:
        raise FabricError("deploy/parameter.yml looks for text that is gone; put it back: " + "; ".join(missing))


def _refuse_uncommitted_changes() -> str:
    """The commit about to be published. Without this check nobody could say later what a stage contains."""

    def git(*command: str) -> str:
        try:
            done = subprocess.run(["git", *command], cwd=ROOT, capture_output=True, text=True, check=True)
        except (OSError, subprocess.CalledProcessError) as error:
            raise FabricError(f"git {command[0]} failed: {getattr(error, 'stderr', None) or error}") from error
        return done.stdout.strip()

    if changed := git("status", "--porcelain", "--", "fabric", "deploy/parameter.yml"):
        raise FabricError(f"commit or undo these changes first, or pass --allow-dirty:\n{changed}")
    return git("rev-parse", "HEAD")


def create_pipeline(fabric: Fabric, args) -> None:
    """Creates the deployment pipeline and assigns the three existing workspaces. Safe to repeat after a failure."""
    workspaces = {stage: fabric.workspace(name) for stage, name in STAGES.items()}  # all must exist before we start
    existing = [p["id"] for p in fabric.pages("deploymentPipelines") if p["displayName"] == PIPELINE]
    if existing:
        pipeline = existing[0]
    else:
        stages = [{"displayName": s, "isPublic": s == "prod"} for s in STAGES]
        pipeline = fabric.call("POST", "deploymentPipelines", {"displayName": PIPELINE, "stages": stages}).json()["id"]
    found = fabric.pages(f"deploymentPipelines/{pipeline}/stages")
    if unknown := {s["displayName"] for s in found} ^ set(STAGES):
        raise FabricError(f"the stages of {PIPELINE} must be {list(STAGES)}; missing or unknown: {sorted(unknown)}")
    for stage in found:
        workspace = workspaces[stage["displayName"]]
        if stage.get("workspaceId") == workspace:
            continue
        path = f"deploymentPipelines/{pipeline}/stages/{stage['id']}/assignWorkspace"
        fabric.call("POST", path, {"workspaceId": workspace})
    print(f"{PIPELINE} is ready; add the deployment rules listed in docs/promotion.md before the second deployment")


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
    if missing := {args.to, PREVIOUS[args.to]} - set(stages):
        raise FabricError(f"{PIPELINE} has no stage called {sorted(missing)}, found {sorted(stages)}")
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


def _not_in_git(fabric: Fabric, workspace: str) -> list[str]:
    """Items that a stage still has although Git does not. Deleting one can delete data, so a person decides."""
    known = set()
    for path in (ROOT / "fabric").rglob(".platform"):
        item = json.loads(path.read_text(encoding="utf-8"))["metadata"]
        known.add((item["type"], item["displayName"]))
    live = {(i["type"], i["displayName"]) for i in fabric.pages(f"workspaces/{workspace}/items")}
    # Fabric creates the SQL endpoint of a lakehouse itself.
    return sorted(f"{name}.{kind}" for kind, name in live - known if kind != "SQLEndpoint")


def release(fabric: Fabric, args) -> None:
    """The alternative to `promote`: publishes this checkout with fabric-cicd. See docs/promotion.md."""
    import yaml
    from azure.identity import DefaultAzureCredential
    from fabric_cicd import FabricWorkspace

    parameters = ROOT / "deploy" / "parameter.yml"
    commit = "uncommitted changes" if args.allow_dirty else _refuse_uncommitted_changes()
    rules = yaml.safe_load(parameters.read_text(encoding="utf-8"))["find_replace"]
    _refuse_placeholders(
        {f"deploy/parameter.yml, {args.stage}": "\n".join(r["replace_value"][args.stage] for r in rules)}
    )
    _refuse_rules_without_a_match(rules)

    workspace = fabric.workspace(STAGES[args.stage])
    target = FabricWorkspace(
        workspace_id=workspace,
        environment=args.stage,
        repository_directory=str(ROOT / "fabric"),
        parameter_file_path=str(parameters),
        token_credential=DefaultAzureCredential(),
    )
    # In fabric-cicd 1.6.0, Lakehouse shortcuts publish before Eventhouse/KQLDatabase exist.
    # On a fresh workspace, bootstrap items first and publish shortcuts on a second pass.
    if not _has_kql_database(fabric, workspace):
        _publish_items(target, publish_shortcuts=False)
    _publish_items(target, publish_shortcuts=True)
    print(f"{STAGES[args.stage]} is at {commit}")
    if extra := _not_in_git(fabric, workspace):
        print(f"WARNING: not in Git, but still in {STAGES[args.stage]}: {', '.join(extra)}. Delete them by hand")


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
    r.add_argument("--allow-dirty", action="store_true", help="publish even with uncommitted changes")
    r.set_defaults(run=release)

    args = p.parse_args()
    try:
        with Fabric(entra_token()) as fabric:
            args.run(fabric, args)
    except (FabricError, httpx.HTTPError) as error:
        raise SystemExit(f"opsdeploy: {error}") from error


if __name__ == "__main__":
    main()
