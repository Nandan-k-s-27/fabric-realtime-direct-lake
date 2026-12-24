"""Plays the Activator locally: runs the rules stored in fabric/act_operations.Reflex.

The queries, keys and thresholds are read from the item definition, so a test of this class is also a test
that the definition is wired up correctly.
"""

import json
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from local.kusto import Kusto

DEFINITION = Path(__file__).parents[1] / "fabric" / "act_operations.Reflex" / "ReflexEntities.json"


@dataclass(frozen=True)
class Rule:
    name: str
    query: str
    key: str
    column: str
    threshold: float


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

    def __init__(self, kusto: Kusto):
        self.kusto, self.rules = kusto, rules()
        self._above: dict[tuple[str, str], bool] = {}

    def evaluate(self, at: datetime | None = None) -> list[tuple[str, str]]:
        """(rule, key) of every new alert. `at` replays a past moment."""
        alerts = []
        for rule in self.rules:
            moment = f"(datetime({at.isoformat()}))" if at else "()"
            for row in self.kusto.query(rule.query.replace("()", moment)):
                key = (rule.name, row[rule.key])
                above = row[rule.column] > rule.threshold
                if above and not self._above.get(key):
                    alerts.append(key)
                self._above[key] = above
        return alerts
