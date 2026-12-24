"""Reads the few TMDL facts the tests need. It is not a validator: tests/tmdl/ uses Microsoft's own parser."""

import re
from dataclasses import dataclass, field
from pathlib import Path

NAME = r"(?:'((?:[^']|'')+)'|([^\s=.]+))"


@dataclass
class Table:
    name: str
    columns: dict[str, dict[str, str]] = field(default_factory=dict)
    measures: dict[str, str] = field(default_factory=dict)
    entity: str | None = None


def _name(match: re.Match, first: int = 1) -> str:
    return (match[first] or match[first + 1]).replace("''", "'")


def read_tables(definition: Path) -> dict[str, Table]:
    tables = {}
    for path in sorted((definition / "tables").glob("*.tmdl")):
        table, column = None, None
        for line in path.read_text(encoding="utf-8").splitlines():
            if m := re.match(rf"table {NAME}$", line):
                table = tables[_name(m)] = Table(_name(m))
            elif m := re.match(rf"\tmeasure {NAME} = (.+)$", line):
                table.measures[_name(m)], column = m[3], None
            elif m := re.match(rf"\tcolumn {NAME}$", line):
                column = table.columns[_name(m)] = {}
            elif re.match(r"\t\S", line):
                column = None
            elif column is not None and (m := re.match(r"\t\t(\w+): (.+)$", line)):
                column[m[1]] = m[2]
            elif m := re.match(r"\t\t\tentityName: (\w+)$", line):
                table.entity = m[1]
    return tables


def read_relationships(definition: Path) -> list[tuple[tuple[str, str], tuple[str, str]]]:
    text = (definition / "relationships.tmdl").read_text(encoding="utf-8")
    end = rf"{NAME}\.{NAME}"
    pairs = re.finditer(rf"fromColumn: {end}\n\ttoColumn: {end}", text)
    return [((_name(m), _name(m, 3)), (_name(m, 5), _name(m, 7))) for m in pairs]
