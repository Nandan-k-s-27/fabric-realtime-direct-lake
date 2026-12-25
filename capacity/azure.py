"""Reads, scales, pauses and resumes one Fabric capacity. Needs the custom role in deploy/azure.bicep."""

import os
import time
from collections.abc import Callable

import httpx

from deploy.fabric import RETRY_STATUSES, _retry_after

SCOPE = "https://management.azure.com/.default"
VERSION = "2023-11-01"
REQUIRED_ENV = ("AZURE_SUBSCRIPTION_ID", "AZURE_RESOURCE_GROUP", "FABRIC_CAPACITY_NAME")


class Capacity:
    def __init__(self, token: Callable[[], str], transport: httpx.BaseTransport | None = None, sleep=time.sleep):
        missing = [k for k in REQUIRED_ENV if not os.environ.get(k)]
        if missing:
            raise RuntimeError(f"missing required environment variables: {', '.join(missing)}")
        subscription, group, name = (os.environ[k] for k in REQUIRED_ENV)
        self._url = (
            f"https://management.azure.com/subscriptions/{subscription}/resourceGroups/{group}"
            f"/providers/Microsoft.Fabric/capacities/{name}"
        )
        self._token, self._sleep = token, sleep
        self._http = httpx.Client(timeout=60, transport=transport)

    def __enter__(self) -> "Capacity":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        self._http.close()

    def _call(self, method: str, action: str = "", body: dict | None = None) -> httpx.Response:
        url = f"{self._url}{action}?api-version={VERSION}"
        attempts = 6
        answer: httpx.Response | None = None
        for attempt in range(attempts):
            headers = {"Authorization": f"Bearer {self._token()}"}
            try:
                answer = self._http.request(method, url, json=body, headers=headers)
            except httpx.TransportError as error:
                if attempt == attempts - 1:
                    raise RuntimeError(f"{method} {action or 'capacity'}: {error}") from error
                self._sleep(min(2**attempt, 30))
                continue
            if answer.status_code not in RETRY_STATUSES:
                break
            if attempt < attempts - 1:
                default_wait = 15 if answer.status_code == 429 else min(2**attempt, 30)
                self._sleep(_retry_after(answer.headers.get("Retry-After"), default_wait, cap=60))
        assert answer is not None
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

    def _settled(self, minutes: float = 10) -> dict:
        """Waits while Azure is Resuming, Scaling and so on: it refuses a new action until that is done."""
        start = time.monotonic()
        while (now := self.status())["state"].endswith("ing") and time.monotonic() - start < minutes * 60:
            self._sleep(5)
        return now

    def pause(self) -> float:
        now = self._settled()
        if now["state"] != "Paused":
            self._call("POST", "/suspend")
        return self._wait(now | {"state": "Paused"})

    def resume(self) -> float:
        now = self._settled()
        if now["state"] != "Active":
            self._call("POST", "/resume")
        return self._wait(now | {"state": "Active"})

    def scale(self, sku: str) -> float:
        now = self._settled()
        if now["sku"] != sku:
            self._call("PATCH", body={"sku": {"name": sku, "tier": "Fabric"}})
        # Scaling a paused capacity leaves it paused; only wait for Active when it was not paused.
        target_state = "Paused" if now["state"] == "Paused" else "Active"
        return self._wait({"sku": sku, "state": target_state})
