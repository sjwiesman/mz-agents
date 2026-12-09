"""OpenTelemetry spans for the runtime's and the endpoint's work, when the OpenTelemetry API is importable.

Install the `otel` extra (`opentelemetry-api`) and configure a tracer provider in the process that runs the
runtime or the endpoint. The runtime emits:

    invoke   one invocation of a due case, through the runs it records, with the `Invoke`s it sent
    fetch    one lookup of snapshot keys in Materialize, with how many keys it asked for
    serve    one `Invoke` sent to a worker and answered, with its snapshot size, the fetches it answered,
             the time they took and its status
    record   the write transaction that records one run
    admit    an effect's reserve-then-recheck, with whether it was admitted
    act      one `Act` sent to a worker, with its attempt number and outcome
    seal     one seal of a case, step or iteration, with whether it was reserved first

The endpoint emits:

    body     one attempt of a workflow's body, with its number and its status, `miss` when it ended on a
             key the snapshot lacks

Attributes are prefixed `mz_workflows.`. Without the API, `span` returns a shared no-op context manager and
nothing is imported.
"""

from __future__ import annotations

from contextlib import AbstractContextManager, nullcontext
from typing import Any


class _NoSpan:
    def set_attribute(self, key: str, value: Any) -> None: ...


_NO_SPAN = nullcontext(_NoSpan())

try:
    from opentelemetry import trace as _trace
except ImportError:
    _tracer = None
else:
    _tracer = _trace.get_tracer("mz_workflows")


def span(name: str, **attributes: str | int | bool | None) -> AbstractContextManager[Any]:
    """A context manager around one span named `name`, yielding the span, whose `set_attribute` records
    what is known only at the end. Each keyword becomes the attribute `mz_workflows.<keyword>`, and one that is
    None is left out."""
    if _tracer is None:
        return _NO_SPAN
    return _tracer.start_as_current_span(
        name, attributes={f"mz_workflows.{k}": v for k, v in attributes.items() if v is not None}
    )


def annotate(**attributes: str | int | bool) -> None:
    """Sets `mz_workflows.<keyword>` attributes on the current span, if there is one."""
    if _tracer is not None:
        current = _trace.get_current_span()
        for k, v in attributes.items():
            current.set_attribute(f"mz_workflows.{k}", v)
