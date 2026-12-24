"""A small client for the Kusto REST API. Works against the local emulator and a Fabric Eventhouse."""

import re
from collections.abc import Callable, Iterable
from pathlib import Path

import httpx

KQL = Path(__file__).parents[1] / "kql"
FABRIC_ONLY = {"06_onelake.kql"}


class KustoError(RuntimeError):
    pass


class Kusto:
    def __init__(
        self, url: str = "http://127.0.0.1:18080", database: str = "ops", token: Callable[[], str] | None = None
    ):
        self.database = database
        self._http = httpx.Client(base_url=url, timeout=120)
        self._token = token

    def _post(self, path: str, text: str, database: str | None) -> list[dict]:
        headers = {"Authorization": f"Bearer {self._token()}"} if self._token else {}
        body = {"db": database or self.database, "csl": text}
        answer = self._http.post(path, json=body, headers=headers)
        if answer.status_code != 200:
            raise KustoError(f"{answer.status_code}: {answer.text[:600]}\n--- in\n{text[:400]}")
        table = answer.json()["Tables"][0]
        names = [c["ColumnName"] for c in table["Columns"]]
        return [dict(zip(names, row, strict=True)) for row in table["Rows"]]

    def command(self, text: str, database: str | None = None) -> list[dict]:
        return self._post("/v1/rest/mgmt", text, database)

    def query(self, text: str) -> list[dict]:
        return self._post("/v1/rest/query", text, None)

    def recreate(self) -> None:
        """Drops and creates this client's database. Local emulator only."""
        if self._token:
            raise KustoError("recreate() is for the local emulator")
        existing = {r["DatabaseName"] for r in self.command(".show databases", "NetDefaultDB")}
        if self.database in existing:
            self.command(f".drop database {self.database}", "NetDefaultDB")
        self.command(f".create database {self.database} volatile", "NetDefaultDB")

    def apply(self, script: str) -> None:
        for statement in commands(script):
            self.command(statement)

    def ingest(self, payloads: Iterable[bytes]) -> None:
        """Appends messages to AppEventsRaw, one per row, as the Eventstream destination does."""
        rows = b"\n".join(payloads).decode()
        if rows:
            options = 'format = "json", ingestionMappingReference = "app_events_payload"'
            self.command(f".ingest inline into table AppEventsRaw with ({options}) <|\n{rows}")


def commands(script: str) -> list[str]:
    """Splits a script into commands. A command starts at a line that begins with a dot."""
    text = re.sub(r"^\s*//.*\n", "", script, flags=re.M)
    return [c.strip() for c in re.split(r"^(?=\.)", text, flags=re.M) if c.strip()]


def schema_script() -> str:
    """The local part of kql/, in order."""
    return "\n".join(p.read_text(encoding="utf-8") for p in sorted(KQL.glob("*.kql")) if p.name not in FABRIC_ONLY)
