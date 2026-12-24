"""Reads, scales, pauses and resumes one Fabric capacity. Needs the custom role in deploy/azure.bicep."""

import os
import time
from collections.abc import Callable

import httpx

SCOPE = "https://management.azure.com/.default"
VERSION = "2023-11-01"


class Capacity:
    def __init__(self, token: Callable[[], str], transport: httpx.BaseTransport | None = None, sleep=time.sleep):
        subscription, group, name = (
            os.environ[k] for k in ("AZURE_SUBSCRIPTION_ID", "AZURE_RESOURCE_GROUP", "FABRIC_CAPACITY_NAME")
        )
        self._url = (
            f"https://management.azure.com/subscriptions/{subscription}/resourceGroups/{group}"
            f"/providers/Microsoft.Fabric/capacities/{name}"
        )
        self._token, self._sleep = token, sleep
        self._http = httpx.Client(timeout=60, transport=transport)

    def _call(self, method: str, action: str = "", body: dict | None = None) -> httpx.Response:
        headers = {"Authorization": f"Bearer {self._token()}"}
        url = f"{self._url}{action}?api-version={VERSION}"
        answer = self._http.request(method, url, json=body, headers=headers)
        if answer.status_code >= 400:
            raise RuntimeError(f"{method} {action or 'capacity'}: {answer.status_code} {answer.text[:400]}")
        return answer

    def status(self) -> dict:
        body = self._call("GET").json()
        return {"sku": body["sku"]["name"], "state": body["properties"]["state"]}

    def _wait(self, wanted: dict, minutes: float = 15) -> float:
        """Polls until the capacity reports `wanted`. Returns the seconds that took."""
        start = time.monotonic()
        while (now := self.status()) != wanted:
            if now["state"] == "Failed" or time.monotonic() - start > minutes * 60:
                raise RuntimeError(f"wanted {wanted}, the capacity reports {now}")
            self._sleep(5)
        return round(time.monotonic() - start, 1)

    def pause(self) -> float:
        now = self.status()
        if now["state"] != "Paused":
            self._call("POST", "/suspend")
        return self._wait(now | {"state": "Paused"})

    def resume(self) -> float:
        now = self.status()
        if now["state"] != "Active":
            self._call("POST", "/resume")
        return self._wait(now | {"state": "Active"})

    def scale(self, sku: str) -> float:
        if self.status()["sku"] != sku:
            self._call("PATCH", body={"sku": {"name": sku, "tier": "Fabric"}})
        return self._wait({"sku": sku, "state": "Active"})
