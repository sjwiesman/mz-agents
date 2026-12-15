"""Install the stock fixture with the shared engine and an optional scheduling experiment."""

from pathlib import Path

from mz_workflows.runtime.install import SQL
from tests.reference.cycle import SCHEMA

HERE = Path(__file__).parent


def schema(tmp: Path, *, priority=False):
    events = (HERE / "events.sql").read_text().replace("CREATE VIEW input_rows", "CREATE VIEW event_rows")
    (tmp / "events.sql").write_text(events)
    scripts = [str(tmp / "events.sql"), "local_inputs.sql", *SCHEMA[1:]]
    if priority:
        requests = (SQL / "requests.sql").read_text()
        requests = requests.replace("CREATE VIEW ready AS", "CREATE VIEW candidates AS")
        i = requests.index("CREATE INDEX ready_idx")
        (tmp / "priority.sql").write_text(requests[:i] + (HERE / "local_priority.sql").read_text() + requests[i:])
        scripts[scripts.index(str(SQL / "requests.sql"))] = str(tmp / "priority.sql")
    return scripts
