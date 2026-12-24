import os

import httpx
import pytest

from local.kusto import Kusto, schema_script

KUSTO_URL = f"http://127.0.0.1:{os.environ.get('KUSTO_PORT', '18080')}"


def unavailable(what: str):
    """Skips on a laptop. In CI a missing service must fail, or the job would pass without testing anything."""
    if os.environ.get("CI"):
        pytest.fail(what)
    pytest.skip(what)


@pytest.fixture(scope="session")
def new_database():
    """Creates a database with the schema from kql/ and drops all of them at the end."""
    admin = Kusto(KUSTO_URL)
    try:
        admin.command(".show version", "NetDefaultDB")
    except httpx.TransportError:
        unavailable("the Kusto emulator is not running: docker compose up -d --wait kusto")
    made = []

    def make(name: str, script: str | None = None) -> Kusto:
        kusto = Kusto(KUSTO_URL, f"test_{os.getpid()}_{name}")
        made.append(kusto.database)
        kusto.recreate()
        kusto.apply(schema_script() if script is None else script)
        return kusto

    yield make
    for name in made:
        admin.command(f".drop database {name} ifexists", "NetDefaultDB")
