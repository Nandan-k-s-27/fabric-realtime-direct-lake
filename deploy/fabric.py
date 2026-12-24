"""The few Fabric REST calls this project needs."""

import time
from collections.abc import Callable
from typing import Any

import httpx

URL = "https://api.fabric.microsoft.com/v1"
SCOPE = "https://api.fabric.microsoft.com/.default"


class FabricError(RuntimeError):
    pass


def entra_token(scope: str = SCOPE) -> Callable[[], str]:
    """Your own `az login` on a laptop, the federated identity in GitHub Actions."""
    from azure.identity import DefaultAzureCredential

    credential = DefaultAzureCredential()
    return lambda: credential.get_token(scope).token


class Fabric:
    def __init__(self, token: Callable[[], str], transport: httpx.BaseTransport | None = None, sleep=time.sleep):
        self._token, self._sleep = token, sleep
        self._http = httpx.Client(timeout=120, transport=transport)

    def call(self, method: str, path: str, body: dict | None = None) -> httpx.Response:
        url = path if path.startswith("https://") else f"{URL}/{path}"
        for _ in range(6):
            answer = self._http.request(method, url, json=body, headers={"Authorization": f"Bearer {self._token()}"})
            if answer.status_code != 429:
                break
            self._sleep(int(answer.headers.get("Retry-After", 30)))
        if answer.status_code >= 400:
            raise FabricError(f"{method} {url}: {answer.status_code} {answer.text[:600]}")
        return answer

    def pages(self, path: str) -> list[dict]:
        rows, page = [], self.call("GET", path).json()
        while True:
            rows += page["value"]
            if not page.get("continuationUri"):
                return rows
            page = self.call("GET", page["continuationUri"]).json()

    def _poll(self, answer: httpx.Response, minutes: float) -> dict:
        """Follows the Location header until the status is final."""
        waited, url = 0, answer.headers["Location"]
        while waited < minutes * 60:
            pause = min(int(answer.headers.get("Retry-After", 10)), 30)
            self._sleep(pause)
            waited += pause
            answer = self.call("GET", url)
            state = answer.json()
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
        state = self._poll(self.call("POST", path, body), minutes)
        if state["status"] != "Completed":
            raise FabricError(f"{path}: {state['status']} {state.get('failureReason')}")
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
