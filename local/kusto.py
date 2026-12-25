"""A small client for the Kusto REST API. Works against the local emulator and a Fabric Eventhouse."""

import re
import time
from collections.abc import Callable, Iterable
from pathlib import Path

import httpx

KQL = Path(__file__).parents[1] / "kql"
FABRIC_ONLY = {"06_onelake.kql"}
_TRANSIENT_STATUSES = {429, 502, 503, 504}
_MAX_INLINE_BYTES = 512_000


class KustoError(RuntimeError):
    pass


class Kusto:
    def __init__(
        self,
        url: str = "http://127.0.0.1:18080",
        database: str = "ops",
        token: Callable[[], str] | None = None,
        retries: int = 3,
    ):
        self.database = database
        self._http = httpx.Client(base_url=url, timeout=120)
        self._token = token
        self._retries = retries

    def close(self) -> None:
        self._http.close()

    def __enter__(self) -> "Kusto":
        return self

    def __exit__(self, *_) -> None:
        self.close()

    def _post(self, path: str, text: str, database: str | None) -> list[dict]:
        body = {"db": database or self.database, "csl": text}
        answer = None
        for attempt in range(self._retries):
            headers = {"Accept": "application/json"}  # the plain-text errors leave out the reason
            if self._token:
                headers["Authorization"] = f"Bearer {self._token()}"
            try:
                answer = self._http.post(path, json=body, headers=headers)
            except httpx.TransportError as exc:
                if attempt + 1 >= self._retries:
                    raise KustoError(f"transport error after {self._retries} attempts: {exc}") from exc
                time.sleep(0.5 * (2**attempt))
                continue
            if answer.status_code in _TRANSIENT_STATUSES and attempt + 1 < self._retries:
                time.sleep(0.5 * (2**attempt))
                continue
            break
        assert answer is not None
        if answer.status_code != 200:
            raise KustoError(f"{answer.status_code}: {_reason(answer)}\n--- in\n{text[:400]}")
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
        """Appends messages to AppEventsRaw in bounded chunks, one per row, as Eventstream does."""
        options = 'format = "json", ingestionMappingReference = "app_events_payload"'
        chunk: list[bytes] = []
        size = 0

        def flush_chunk() -> None:
            nonlocal size
            if not chunk:
                return
            rows = b"\n".join(chunk).decode("utf-8")
            self.command(f".ingest inline into table AppEventsRaw with ({options}) <|\n{rows}")
            chunk.clear()
            size = 0

        for item in payloads:
            if chunk and size + len(item) + 1 > _MAX_INLINE_BYTES:
                flush_chunk()
            chunk.append(item)
            size += len(item) + 1
        flush_chunk()


def _reason(answer: httpx.Response) -> str:
    try:
        error = answer.json()["error"]
        return str(error.get("@message") or error["message"])[:1000]
    except (ValueError, KeyError, TypeError, AttributeError):
        return answer.text[:600]


def commands(script: str) -> list[str]:
    """Splits a script into commands. A command starts at a line that begins with a dot."""
    text = re.sub(r"^\s*//.*\n", "", script, flags=re.M)
    return [c.strip() for c in re.split(r"^(?=\.)", text, flags=re.M) if c.strip()]


def schema_script() -> str:
    """The local part of kql/, in order."""
    return "\n".join(p.read_text(encoding="utf-8") for p in sorted(KQL.glob("*.kql")) if p.name not in FABRIC_ONLY)
