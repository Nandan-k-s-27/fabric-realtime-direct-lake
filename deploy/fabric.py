"""The few Fabric REST calls this project needs."""

import email.utils
import time
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import httpx

URL = "https://api.fabric.microsoft.com/v1"
SCOPE = "https://api.fabric.microsoft.com/.default"
RETRY_STATUSES = frozenset({429, 502, 503, 504})
# Long-running operations sometimes point at a regional host such as wabi-<region>-redirect.analysis.windows.net.
TRUSTED_HOST_SUFFIXES = (".fabric.microsoft.com", ".powerbi.com", ".analysis.windows.net")
# A POST starts something: a deployment, a notebook. These answers mean that it certainly did not start.
POST_RETRY_STATUSES = frozenset({429, 503})
NOT_SENT = (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout)


class FabricError(RuntimeError):
    pass


def _retry_after(header: str | None, default: int, cap: int) -> int:
    """Parses RFC 9110 Retry-After (integer seconds or HTTP-date), clamped to [1, cap]."""
    if not header:
        return min(max(default, 1), cap)
    try:
        seconds = int(header)
    except ValueError:
        try:
            target = email.utils.parsedate_to_datetime(header)
            if target.tzinfo is None:
                target = target.replace(tzinfo=UTC)
            seconds = int((target - datetime.now(UTC)).total_seconds())
        except (TypeError, ValueError):
            seconds = default
    return min(max(seconds, 1), cap)


def _check_trusted_url(url: str) -> None:
    """Refuses to forward Fabric bearer tokens to unexpected hosts."""
    parts = urlsplit(url)
    host = (parts.hostname or "").lower()
    if parts.scheme != "https" or not host.endswith(TRUSTED_HOST_SUFFIXES):
        raise FabricError(f"refusing to send bearer token to untrusted URL: {url}")


def _append_path(url: str, suffix: str) -> str:
    """Appends a path suffix (e.g. '/result') without breaking query strings."""
    parts = urlsplit(url)
    path = parts.path.rstrip("/") + "/" + suffix.lstrip("/")
    return urlunsplit((parts.scheme, parts.netloc, path, parts.query, parts.fragment))


def _with_query_param(url: str, key: str, value: str) -> str:
    parts = urlsplit(url)
    params = [(k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True) if k != key]
    params.append((key, value))
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(params), parts.fragment))


def entra_token(scope: str = SCOPE) -> Callable[[], str]:
    """Your own `az login` on a laptop, the federated identity in GitHub Actions."""
    from azure.identity import DefaultAzureCredential

    credential = DefaultAzureCredential()
    return lambda: credential.get_token(scope).token


class Fabric:
    def __init__(self, token: Callable[[], str], transport: httpx.BaseTransport | None = None, sleep=time.sleep):
        self._token, self._sleep = token, sleep
        self._http = httpx.Client(timeout=120, transport=transport)

    def __enter__(self) -> "Fabric":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        self._http.close()

    @staticmethod
    def _json(answer: httpx.Response, url: str) -> dict:
        try:
            data = answer.json()
        except ValueError as error:
            raise FabricError(f"invalid JSON from {url}: {answer.text[:300]}") from error
        if not isinstance(data, dict):
            raise FabricError(f"expected JSON object from {url}, got {type(data).__name__}")
        return data

    def call(self, method: str, path: str, body: dict | None = None) -> httpx.Response:
        url = path if path.startswith("https://") else f"{URL}/{path}"
        _check_trusted_url(url)
        attempts = 6
        starts_something = method == "POST"
        retry_statuses = POST_RETRY_STATUSES if starts_something else RETRY_STATUSES
        answer: httpx.Response | None = None
        for attempt in range(attempts):
            try:
                answer = self._http.request(
                    method, url, json=body, headers={"Authorization": f"Bearer {self._token()}"}
                )
            except httpx.TransportError as error:
                if starts_something and not isinstance(error, NOT_SENT):
                    raise FabricError(f"{method} {url}: {error!r}. It may have started: look before a retry") from error
                if attempt == attempts - 1:
                    raise FabricError(f"{method} {url}: {error!r}") from error
                self._sleep(min(2**attempt, 30))
                continue
            if answer.status_code not in retry_statuses:
                break
            if attempt < attempts - 1:
                default_wait = 30 if answer.status_code == 429 else min(2**attempt, 30)
                self._sleep(_retry_after(answer.headers.get("Retry-After"), default_wait, cap=60))
        assert answer is not None
        if answer.status_code >= 400:
            raise FabricError(f"{method} {url}: {answer.status_code} {answer.text[:600]}")
        return answer

    def pages(self, path: str) -> list[dict]:
        rows: list[dict] = []
        url = path if path.startswith("https://") else f"{URL}/{path}"
        base_url = url
        while True:
            page = self._json(self.call("GET", url), url)
            if "value" not in page:
                raise FabricError(f"missing 'value' key in paged response from {url}")
            rows += page["value"]
            if page.get("continuationUri"):
                url = page["continuationUri"]
            elif page.get("continuationToken"):
                url = _with_query_param(base_url, "continuationToken", page["continuationToken"])
            else:
                return rows

    def _poll(self, answer: httpx.Response, minutes: float) -> dict:
        """Follows the Location header until the status is final."""
        url = answer.headers.get("Location")
        if not url:
            raise FabricError(f"202 response missing Location header: {answer.text[:300]}")
        waited = 0
        while waited < minutes * 60:
            pause = _retry_after(answer.headers.get("Retry-After"), default=10, cap=30)
            self._sleep(pause)
            waited += pause
            answer = self.call("GET", url)
            state = self._json(answer, url)
            if not state.get("status"):
                raise FabricError(f"no status in the answer from {url}: {answer.text[:300]}")
            if state["status"] not in ("NotStarted", "Running", "InProgress"):
                return state
        raise FabricError(f"no result after {minutes} minutes: {url}")

    def operation(self, path: str, body: dict | None = None, minutes: float = 30) -> None:
        """A long-running operation, such as a deployment."""
        answer = self.call("POST", path, body)
        if answer.status_code == 202:
            state = self._poll(answer, minutes)
            if state["status"] != "Succeeded":
                raise FabricError(f"{path}: {state}")

    def job(self, path: str, body: dict | None = None, minutes: float = 60) -> dict:
        """An item job, such as a notebook run. `Deduped` means that nothing ran, so it counts as a failure."""
        answer = self.call("POST", path, body)
        state = self._poll(answer, minutes) if answer.status_code == 202 else self._json(answer, path)
        if state.get("status") != "Completed":
            raise FabricError(f"{path}: {state.get('status')} {state.get('failureReason')}")
        return state

    def workspace(self, name: str) -> str:
        return self._id(self.pages("workspaces"), name, "workspace")

    def item(self, workspace: str, kind: str, name: str) -> str:
        return self._id(self.pages(f"workspaces/{workspace}/items?type={kind}"), name, kind)

    @staticmethod
    def _id(rows: list[dict], name: str, what: str) -> str:
        found = [r["id"] for r in rows if r["displayName"] == name]
        if len(found) != 1:
            raise FabricError(f"expected one {what} called {name!r}, found {len(found)}")
        return found[0]

    def set_active_value_set(self, workspace: str, value_set: str, name: str = "vl_ops") -> None:
        """Activates the named value set on the workspace's Variable Library."""
        library_id = self.item(workspace, "VariableLibrary", name)
        path = f"workspaces/{workspace}/VariableLibraries/{library_id}"
        self.call("PATCH", path, {"properties": {"activeValueSetName": value_set}})

    def run_notebook(self, workspace: str, name: str, minutes: float = 60, **parameters: Any) -> dict:
        kinds = {bool: "Boolean", str: "Text"}
        body = {"parameters": [{"name": k, "value": v, "type": kinds[type(v)]} for k, v in parameters.items()]}
        notebook = self.item(workspace, "Notebook", name)
        path = f"workspaces/{workspace}/notebooks/{notebook}/jobs/execute/instances?beta=false"
        return self.job(path, body if parameters else {}, minutes)

    def refresh_lake_views(self, workspace: str, lakehouse: str = "lh_core", minutes: float = 60) -> dict:
        lakehouse_id = self.item(workspace, "Lakehouse", lakehouse)
        path = f"workspaces/{workspace}/lakehouses/{lakehouse_id}/jobs/refreshMaterializedLakeViews/instances"
        return self.job(path, minutes=minutes)
