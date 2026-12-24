"""Runs the Fabric notebooks on a plain local Spark.

The notebooks are executed as they are in Git. Only what open-source Spark lacks is translated:
materialized lake views become cached views with the constraints applied, `schema.table` becomes a view
name, and OneLake paths become a local folder.
"""

import re
from pathlib import Path
from types import SimpleNamespace

FABRIC = Path(__file__).parents[1] / "fabric"
SCHEMAS = "bronze|silver|quarantine|gold"
MLV = re.compile(
    r"CREATE OR REPLACE MATERIALIZED LAKE VIEW (?P<name>[\w.]+)\s*"
    r"(?P<rules>\(\s*CONSTRAINT.*?\)\s*(?=TBLPROPERTIES|USING|AS\b))?"
    r"(?:USING OneLake_Files\s*OPTIONS \((?P<options>.*?)\)\s*)?"
    r"(?:TBLPROPERTIES \((?P<props>.*?)\)\s*)?"
    r"AS\s+(?P<select>.*)",
    re.S,
)
RULE = re.compile(r"CONSTRAINT (\w+) CHECK \((.*?)\) ON MISMATCH (DROP|FAIL)", re.S)


def cells(notebook: str) -> list[tuple[str, str]]:
    """(language, source) of each code cell in a notebook stored in Fabric's Git format."""
    text = (FABRIC / f"{notebook}.Notebook" / "notebook-content.py").read_text(encoding="utf-8")
    out = []
    for block in re.split(r"^# (?=CELL \*|PARAMETERS CELL \*|MARKDOWN \*|METADATA \*)", text, flags=re.M):
        if block.startswith(("CELL", "PARAMETERS CELL")):
            source = block.split("\n", 1)[1].strip()
            if source.startswith("# MAGIC %%sql"):
                lines = source.splitlines()[1:]
                out.append(("sql", "\n".join(line.removeprefix("# MAGIC").removeprefix(" ") for line in lines)))
            else:
                out.append(("python", source))
    return out


def statements(sql: str) -> list[str]:
    bare = "\n".join(line for line in sql.splitlines() if not line.strip().startswith("--"))
    return [s.strip() for s in bare.split(";") if s.strip()]


class Lakehouse:
    def __init__(self, spark, files: Path):
        self.spark, self.files = spark, files
        self.dropped: dict[str, int] = {}

    def run(self, notebook: str, **overrides) -> dict:
        """Executes every cell. `overrides` replace top-level assignments, like notebook parameters."""
        context = {"defaultLakehouseWorkspaceId": "workspace", "defaultLakehouseId": "lakehouse"}
        scope = {
            "spark": self,
            "notebookutils": SimpleNamespace(runtime=SimpleNamespace(context=context)),
        }
        for language, source in cells(notebook):
            if language == "sql":
                for statement in statements(source):
                    self.sql(statement)
            else:
                for name, value in overrides.items():
                    line = f"{name} = {value!r}"
                    source = re.sub(rf"^{name} = .*$", lambda _, line=line: line, source, flags=re.M)
                exec(compile(source, notebook, "exec"), scope)
        return scope

    def view(self, name: str, frame) -> None:
        # A checkpoint, not a cache: otherwise every query plans the whole chain back to the files again.
        frame.localCheckpoint().createOrReplaceTempView(name.replace(".", "__"))

    def sql(self, text: str):
        text = text.strip()
        if text.startswith("CREATE SCHEMA"):
            return None
        if table := re.match(r"CREATE TABLE IF NOT EXISTS ([\w.]+) \((.*)\)", text, re.S):
            columns = (f"CAST(NULL AS {kind}) AS {name}" for name, kind in re.findall(r"(\w+) (\w+)", table[2]))
            return self.view(table[1], self.spark.range(0).selectExpr(*columns))
        if not text.startswith("CREATE"):
            return self.spark.sql(self._local_names(text))
        found = MLV.fullmatch(text)
        if not found:
            raise ValueError(f"Cannot run locally:\n{text}")
        select = self._local_names(found["select"])
        if found["options"]:
            path = re.search(r"'path'\s*=\s*'[^']*/Files/([^']*)'", found["options"])[1]
            # Files are named one by one because listing a folder on Windows needs Hadoop's native library.
            source = self.spark.read.parquet(*sorted(str(f) for f in (self.files / path).glob("*.parquet")))
            source.selectExpr("*", "_metadata.file_path AS __filepath__").createOrReplaceTempView("one_lake_files")
            select += " FROM one_lake_files"
        frame = self.spark.sql(select)
        if found["rules"]:
            frame = frame.localCheckpoint()
        for name, condition, action in RULE.findall(found["rules"] or ""):
            bad = frame.filter(f"NOT coalesce({condition}, false)").count()
            if bad and action == "FAIL":
                raise AssertionError(f"{found['name']}: constraint {name} failed for {bad} rows")
            self.dropped[f"{found['name']}.{name}"] = bad
            frame = frame.filter(condition)
        self.view(found["name"], frame)

    @staticmethod
    def _local_names(sql: str) -> str:
        return re.sub(rf"\b({SCHEMAS})\.(\w+)", r"\1__\2", sql)


def local_spark():
    """A small session that fits next to other programs on a laptop."""
    from pyspark.sql import SparkSession

    settings = {
        "spark.driver.memory": "1g",
        "spark.driver.bindAddress": "127.0.0.1",
        "spark.driver.host": "127.0.0.1",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.shuffle.partitions": "4",
        "spark.sql.sources.parallelPartitionDiscovery.threshold": "10000",
        "spark.ui.enabled": "false",
        "spark.ui.showConsoleProgress": "false",
    }
    builder = SparkSession.builder.master("local[4]").appName("fabric-local")
    for name, value in settings.items():
        builder = builder.config(name, value)
    return builder.getOrCreate()


def build(spark, data: Path) -> Lakehouse:
    """Bronze, Silver and Gold from the output folder of `opsgen history`."""
    lake = Lakehouse(spark, data)
    # In Fabric this is a shortcut to AppEvents, which holds what ParseAppEvents() accepted, repeats included.
    schema = (
        "event_id STRING, event_type STRING, event_time TIMESTAMP, order_id STRING, store_id STRING, "
        "city STRING, provider STRING, amount DECIMAL(18, 2)"
    )
    events = spark.read.schema(schema).json(str(data / "events.jsonl"))
    accepted = events.filter("event_id IS NOT NULL AND event_time IS NOT NULL")
    lake.view("bronze.app_events", accepted.selectExpr("*", "current_timestamp() AS ingested_at"))
    for notebook in ("nb_silver", "nb_gold"):
        lake.run(notebook)
    return lake
