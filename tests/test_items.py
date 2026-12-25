"""Static checks of fabric/: valid JSON, references that resolve, and no environment details."""

import ast
import json
import re
from pathlib import Path

import jsonschema
import pytest
from referencing import Registry, Resource

from local.lakehouse import FABRIC, SCHEMAS, cells, statements
from local.tmdl import read_relationships, read_tables

ROOT = FABRIC.parent
MODEL = FABRIC / "sm_operations.SemanticModel" / "definition"
REPORT = FABRIC / "rpt_operations.Report" / "definition"
EMPTY = "00000000-0000-0000-0000-000000000000"
GUID = re.compile(r"\b[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}\b")
NOTEBOOKS = sorted(p.name.removesuffix(".Notebook") for p in FABRIC.glob("*.Notebook"))


def load(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def all_json():
    return [p for p in FABRIC.rglob("*") if p.suffix in (".json", ".pbir", ".pbism") or p.name == ".platform"]


@pytest.fixture(scope="module")
def schemas():
    """By address, not by `$id`: Microsoft's embedded schemas carry an id that differs from the address."""
    folder, site = ROOT / "tests" / "schemas", "https://developer.microsoft.com/json-schemas/fabric"
    found = {}
    for path in folder.rglob("*.json"):
        address = path.relative_to(folder).as_posix()
        found[f"{site}/{address}" if address.startswith("gitIntegration") else f"{site}/item/{address}"] = load(path)
    return found


@pytest.fixture(scope="module")
def tables():
    return read_tables(MODEL)


def test_json_files_match_their_published_schema(schemas):
    registry = Registry().with_resources((uri, Resource.from_contents(s)) for uri, s in schemas.items())
    checked = 0
    for path in all_json():
        document = load(path)
        if not (isinstance(document, dict) and (uri := document.get("$schema"))):
            continue
        validator = jsonschema.validators.validator_for(schemas[uri])(schemas[uri], registry=registry)
        errors = [f"{'/'.join(map(str, e.absolute_path))}: {e.message}" for e in validator.iter_errors(document)]
        assert not errors, f"{path.relative_to(FABRIC)}: {errors[:3]}"
        checked += 1
    assert checked > 40


def platforms():
    return {p.parent: load(p) for p in FABRIC.rglob(".platform")}


def test_every_item_has_a_unique_id_and_a_matching_folder():
    ids = []
    for folder, platform in platforms().items():
        meta = platform["metadata"]
        assert folder.name == f"{meta['displayName']}.{meta['type']}"
        ids.append(platform["config"]["logicalId"])
    assert len(ids) == len(set(ids))


def test_references_between_items_resolve():
    ids = {p["config"]["logicalId"]: f.name for f, p in platforms().items()}
    eventhouse = "eh_ops.KQLDatabase"

    stream = load(FABRIC / "es_app_events.Eventstream" / "eventstream.json")
    target = stream["destinations"][0]["properties"]
    assert ids[target["itemId"]] == eventhouse
    tables = (ROOT / "kql" / "01_tables.kql").read_text(encoding="utf-8")
    assert f"table {target['tableName']} " in tables
    assert f'mapping "{target["mappingRuleName"]}"' in tables

    shortcuts = {s["name"]: s for s in load(FABRIC / "lh_core.Lakehouse" / "shortcuts.metadata.json")}
    assert ids[shortcuts["app_events"]["target"]["oneLake"]["itemId"]] == eventhouse

    dashboard = load(FABRIC / "rtd_operations.KQLDashboard" / "RealTimeDashboard.json")
    assert ids[dashboard["dataSources"][0]["databaseArtifactId"]] == eventhouse

    for entity in load(FABRIC / "act_operations.Reflex" / "ReflexEntities.json"):
        if item := entity["payload"].get("eventhouseItem"):
            assert ids[item["targetUniqueIdentifier"]] == eventhouse

    for name in NOTEBOOKS:
        text = (FABRIC / f"{name}.Notebook" / "notebook-content.py").read_text(encoding="utf-8")
        assert ids[re.search(r'"default_lakehouse": "(.+?)"', text)[1]] == "lh_core.Lakehouse"


def test_no_environment_details_in_git():
    """References to this workspace stay all zeros, so that they mean "the same workspace" in every stage.

    The exception is expressions.tmdl: the model's parameters hold the values of dev, and rules replace them.
    """
    for path in FABRIC.rglob("*"):
        if path.is_file():
            text = path.read_text(encoding="utf-8")
            assert "SharedAccessKey" not in text and "AccountKey=" not in text, path
            for name, value in re.findall(r'"?(\w*[wW]orkspace_?[iI]d)"?\s*[:=]\s*"([^"]*)"', text):
                if path.name == "expressions.tmdl":
                    continue
                assert value == EMPTY, f"{path.name}: {name} is {value}"


@pytest.mark.parametrize("name", NOTEBOOKS)
def test_notebook_cells_are_valid(name):
    found = cells(name)
    assert found
    for language, source in found:
        if language == "sql":
            assert statements(source)
        else:
            ast.parse("\n".join(line for line in source.splitlines() if not line.startswith("%")))


def test_notebooks_read_only_tables_that_exist():
    text = {n: "\n".join(source for _, source in cells(n)) for n in NOTEBOOKS}
    made = set(re.findall(rf"(?:VIEW|EXISTS) ((?:{SCHEMAS})\.\w+)", "\n".join(text.values())))
    entities = [s["name"] for s in load(FABRIC / "lh_core.Lakehouse" / "shortcuts.metadata.json")]
    made |= {f"bronze.{e}" for e in entities}
    used = set(re.findall(rf"\b((?:{SCHEMAS})\.\w+)", "\n".join(text.values())))
    assert used and used <= made, used - made


def model_references(expression: str) -> list[tuple[str | None, str]]:
    """(table, name) for each Table[Column], 'Table'[Column] and [Measure] in a DAX expression."""
    pattern = r"(?:'([^']+)'|\b(\w+))?\[([^\]]+)\]"
    return [(m[1] or m[2], m[3]) for m in re.finditer(pattern, expression)]


def test_measures_and_roles_use_fields_that_exist(tables):
    measures = {name for t in tables.values() for name in t.measures}
    expressions = [e for t in tables.values() for e in t.measures.values()]
    for role in (MODEL / "roles").glob("*.tmdl"):
        expressions += re.findall(r"tablePermission .+? = (.+)", role.read_text(encoding="utf-8"))
    # The model tests in the notebook use the same names.
    expressions += [s for _, s in cells("nb_model_checks") if "[Net Revenue]" in s]
    for expression in expressions:
        for table, name in model_references(expression):
            if table in tables:
                assert name in tables[table].columns, f"{table}[{name}] in {expression[:80]}"
            elif re.match(r"[A-Z]", name):
                assert name in measures, f"[{name}] in {expression[:80]}"


def test_measures_are_documented_and_formatted():
    for path in (MODEL / "tables").glob("*.tmdl"):
        lines = path.read_text(encoding="utf-8").splitlines()
        for n, line in enumerate(lines):
            if line.startswith("\tmeasure "):
                assert lines[n - 1].startswith("\t/// "), line
                assert any(x.startswith("\t\tformatString") for x in lines[n + 1 : n + 4]), line


def test_model_relationships_and_storage(tables):
    pairs = read_relationships(MODEL)
    assert len(pairs) == 9
    for (many, column), (one, key) in pairs:
        assert column in tables[many].columns and key in tables[one].columns
    text = (MODEL / "model.tmdl").read_text(encoding="utf-8")
    assert {t.strip("'") for t in re.findall(r"ref table (.+)", text)} == set(tables)
    assert "discourageImplicitMeasures" in text
    # AzureStorage.DataLake is Direct Lake on OneLake. Sql.Database would allow a fallback to DirectQuery.
    expressions = (MODEL / "expressions.tmdl").read_text(encoding="utf-8")
    assert "AzureStorage.DataLake(" in expressions and "Sql.Database(" not in expressions


def test_every_table_a_viewer_can_reach_is_filtered_by_city(tables):
    role = (MODEL / "roles" / "City Manager.tmdl").read_text(encoding="utf-8")
    filtered = {t.strip("'") for t in re.findall(r"tablePermission (.+?) = ", role)}
    through_store = {many for (many, _), (one, _) in read_relationships(MODEL) if one == "Store"}
    shared = {"Customer", "Product", "Date"}  # no money, no names, no contact details
    assert set(tables) == filtered | through_store | shared


def test_no_personal_data_after_bronze(tables):
    after_bronze = "\n".join(s for n in ("nb_silver", "nb_gold") for lang, s in cells(n) if lang == "sql")
    names = {c["sourceColumn"] for t in tables.values() for c in t.columns.values()}
    for column in ("email", "customer_name"):
        assert column not in after_bronze and column not in names


def test_report_uses_fields_and_measures_that_exist(tables):
    def fields(node):
        if isinstance(node, dict):
            for kind in ("Column", "Measure"):
                if kind in node and "Property" in node[kind]:
                    yield kind, node[kind]["Expression"]["SourceRef"]["Entity"], node[kind]["Property"]
            node = list(node.values())
        if isinstance(node, list):
            for child in node:
                yield from fields(child)

    visuals = list(REPORT.glob("pages/*/visuals/*/visual.json"))
    assert len(visuals) > 20
    for path in visuals:
        visual = load(path)
        assert visual["name"] == path.parent.name
        used = list(fields(visual))
        assert used, path
        for kind, table, name in used:
            known = tables[table].columns if kind == "Column" else tables[table].measures
            assert name in known, f"{path.parent.name}: {table}[{name}]"
        assert "altText" in json.dumps(visual), f"{path.parent.name} has no alternative text"


def test_report_pages_do_not_overlap():
    order = load(REPORT / "pages" / "pages.json")["pageOrder"]
    assert order == ["now", "month", "store"]
    for page in order:
        size = load(REPORT / "pages" / page / "page.json")
        boxes = [load(p)["position"] for p in (REPORT / "pages" / page / "visuals").glob("*/visual.json")]
        for n, a in enumerate(boxes):
            assert a["x"] + a["width"] <= size["width"] and a["y"] + a["height"] <= size["height"]
            for b in boxes[n + 1 :]:
                apart = (
                    a["x"] + a["width"] <= b["x"]
                    or b["x"] + b["width"] <= a["x"]
                    or a["y"] + a["height"] <= b["y"]
                    or b["y"] + b["height"] <= a["y"]
                )
                assert apart, f"{page}: visuals overlap at {a} and {b}"


def test_variable_library_is_consistent_and_has_no_secrets():
    from deploy.cli import STAGES

    vl = FABRIC / "vl_ops.VariableLibrary"
    settings = load(vl / "settings.json")
    variables = load(vl / "variables.json")["variables"]
    known = {v["name"] for v in variables}
    value_sets = sorted(p for p in (vl / "valueSets").glob("*.json"))

    assert settings["valueSetsOrder"] == list(STAGES)
    assert sorted(p.stem for p in value_sets) == sorted(STAGES)

    for path in value_sets:
        doc = load(path)
        assert doc["name"] == path.stem
        for override in doc["variableOverrides"]:
            assert override["name"] in known, f"{path.name}: unknown variable {override['name']}"

    for path in vl.rglob("*"):
        if path.is_file():
            text = path.read_text(encoding="utf-8")
            for forbidden in ("SharedAccessKey", "AccountKey=", "clientSecret", "password"):
                assert forbidden.lower() not in text.lower(), f"{path.name}: contains {forbidden}"


def _split_top_level(text: str) -> list[str]:
    parts, buf, depth = [], [], 0
    for ch in text:
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        elif ch == "," and depth == 0:
            parts.append("".join(buf).strip())
            buf = []
            continue
        buf.append(ch)
    if buf:
        parts.append("".join(buf).strip())
    return [p for p in parts if p]


def _kql_projected_columns(kql_text: str, function_name: str) -> set[str]:
    match = re.search(rf"\b{function_name}\s*\((.*?)\)\s*\{{(.*?)\n\}}", kql_text, re.S)
    assert match, f"missing KQL function {function_name}"
    project = re.findall(r"\|\s*project\s+([^|}]+)", match.group(2))
    assert project, f"no project clause in {function_name}"
    columns = set()
    for token in _split_top_level(project[-1]):
        columns.add(token.split("=", 1)[0].strip() if "=" in token else token)
    return columns


def test_live_model_columns_match_kql_output(tables):
    kql_text = (ROOT / "kql" / "05_operations.kql").read_text(encoding="utf-8")
    mapping = {
        "Live Payments": "PaymentFailureStatus",
        "Live Silent Stores": "StoreStatus",
    }
    for table_name, fn_name in mapping.items():
        projected = _kql_projected_columns(kql_text, fn_name)
        for col in tables[table_name].columns.values():
            assert col["sourceColumn"] in projected, (
                f"{table_name}.{col['sourceColumn']} not projected by {fn_name} ({sorted(projected)})"
            )
