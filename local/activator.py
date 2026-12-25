"""Plays the Activator locally: runs the rules stored in fabric/act_operations.Reflex.

The queries, keys and thresholds are read from the item definition, so a test of this class is also a test
that the definition is wired up correctly.
"""

import json
import re
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from local.kusto import Kusto

DEFINITION = Path(__file__).parents[1] / "fabric" / "act_operations.Reflex" / "ReflexEntities.json"
_ROOT_CALL = re.compile(r"^(\s*\w+)\(\)(\s*(?:\||$))")


@dataclass(frozen=True)
class Rule:
    name: str
    query: str
    key: str
    column: str
    threshold: float


def _render_query(query: str, at: datetime | None) -> str:
    """Injects `at` into the leading zero-arg function call without touching later `()` in the query."""
    if at is None:
        return query
    moment = f"(datetime({at.isoformat()}))"
    return _ROOT_CALL.sub(lambda m: f"{m[1]}{moment}{m[2]}", query, count=1)


def rules(definition: Path = DEFINITION) -> list[Rule]:
    """Follows each rule back to its query: rule -> attribute -> event -> source."""
    entities = {e["uniqueIdentifier"]: e for e in json.loads(definition.read_text(encoding="utf-8"))}

    def template(entity: dict) -> str:
        return entity["payload"].get("definition", {}).get("instance", "{}")

    def referenced(entity: dict) -> dict:
        return next(e for uid, e in entities.items() if uid in template(entity))

    found = []
    for rule in entities.values():
        if rule["payload"].get("definition", {}).get("type") != "Rule":
            continue
        attribute = referenced(rule)
        source = referenced(referenced(attribute))
        parent = rule["payload"]["parentObject"]
        key = next(
            e["payload"]["name"]
            for e in entities.values()
            if e["payload"].get("parentObject") == parent and "IdentityPartAttribute" in template(e)
        )
        steps = {s["name"]: s for s in json.loads(template(rule))["steps"]}
        detect = {a["name"]: a["value"] for a in steps["ScalarDetectStep"]["rows"][0]["arguments"]}
        if detect["op"] != "BecomesGreaterThan":
            raise ValueError(f"{rule['payload']['name']}: {detect['op']} is not supported locally")
        query = source["payload"]["query"]["queryString"]
        found.append(Rule(rule["payload"]["name"], query, key, attribute["payload"]["name"], detect["value"]))
    return found


class Activator:
    """Raises an alert when a key's value becomes greater than the threshold, not while it stays there."""

    def __init__(self, kusto: Kusto, missing_grace: int = 1):
        self.kusto, self.rules = kusto, rules()
        self.missing_grace = missing_grace
        self._above: dict[tuple[str, str], bool] = {}
        self._missing: dict[tuple[str, str], int] = {}

    def evaluate(self, at: datetime | None = None) -> list[tuple[str, str]]:
        """(rule, key) of every new alert. `at` replays a past moment."""
        alerts = []
        for rule in self.rules:
            rows = self.kusto.query(_render_query(rule.query, at))
            seen: set[tuple[str, str]] = set()
            for row in rows:
                raw_key = row.get(rule.key)
                if raw_key is None:
                    continue
                key = (rule.name, raw_key)
                seen.add(key)
                self._missing.pop(key, None)
                value = row.get(rule.column)
                attempts = row.get("attempts")
                above = value is not None and attempts != 0 and value > rule.threshold
                if above and not self._above.get(key):
                    alerts.append(key)
                self._above[key] = above
            # Clear state for keys that vanished (e.g. traffic dropped to zero) so the next outage re-alerts.
            for key in [k for k in self._above if k[0] == rule.name and k not in seen]:
                misses = self._missing.get(key, 0) + 1
                if misses >= self.missing_grace:
                    self._above.pop(key, None)
                    self._missing.pop(key, None)
                else:
                    self._missing[key] = misses
        return alerts
