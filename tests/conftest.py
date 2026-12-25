import os

import pytest

from local.kusto import Kusto, KustoError, schema_script

KUSTO_URL = f"http://127.0.0.1:{os.environ.get('KUSTO_PORT', '18080')}"


def pytest_terminal_summary(terminalreporter):
    """In GitHub Actions, shows each failure on the pull request, so that nobody has to search the log."""
    if not os.environ.get("GITHUB_ACTIONS"):
        return
    for report in (terminalreporter.stats.get("failed", []) + terminalreporter.stats.get("error", []))[:10]:
        crash = getattr(report.longrepr, "reprcrash", None)
        text = (crash.message if crash else str(report.longrepr))[:1500]
        text = text.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")
        terminalreporter.write_line(f"::error title={report.nodeid.replace('::', ' > ')}::{text}")


def unavailable(what: str):
    """Skips on a laptop. In CI a missing service must fail, or the job would pass without testing anything."""
    if os.environ.get("CI"):
        pytest.fail(what)
    pytest.skip(what)


def _databases():
    """Creates databases with the schema from kql/. Views cost the emulator memory, so each is dropped after use."""
    admin = Kusto(KUSTO_URL)
    try:
        admin.command(".show version", "NetDefaultDB")
    except KustoError:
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


@pytest.fixture
def new_database():
    yield from _databases()


@pytest.fixture(scope="module")
def shared_database():
    yield from _databases()
