"""Profiles the rounds of real workloads: how many each invocation takes, and where their time goes.

    uv run python scripts/round_profile.py                          # every demo in examples/workflows
    uv run python scripts/round_profile.py refunds dunning          # some of them
    uv run python scripts/round_profile.py --scenarios              # tests/scenarios on both engines
    uv run python scripts/round_profile.py --scenarios --engine ddir
    uv run python scripts/round_profile.py --out profile.json
    uv run python scripts/round_profile.py --scenarios --sql        # also time each SQL statement and commit

Collects the runtime's `invoke`, `round`, `fetch` and `record` spans and the endpoint's `body` spans with an
in-memory OpenTelemetry exporter.

The demos run on Materialize only (`MZ_URL`), one after another in this process. `--scenarios` runs each file
of `tests/scenarios` under pytest, one file and one engine at a time, with this module as a pytest plugin that
saves the spans: the same workloads on Materialize and on ddir (`$MZ_WORKFLOWS_DDIR_SERVER`).

Both serve the endpoint in process, so a round's transport here is the ASGI hop plus JSON and pydantic both
ways, not a network: `scripts/transport_bench.py` measures that. Per demo or scenario file, and in total:

invocations         `invoke` spans
runs                runs recorded
rounds              rounds sent; a `needs` round is one the body ended for a key the snapshot lacked
rounds_per_run      rounds over runs: 1.0 means no run needed a `needs` round
needs_share         the share of rounds answered `needs`
rounds_histogram    how many invocations sent 1, 2, 3, ... rounds
ms                  total time in `round`, `body`, `fetch` and `record` spans, and `round` minus `body`
                    as `transport`. Spans of concurrent invocations overlap, so totals can exceed wall time
median_ms           the median of each of those spans
count               how many of each there were
snapshot_keys       the mean and largest number of keys a round carried
tail_ms             p50, p90, p99, max and mean of `fetch`, `record`, `invoke` and `round`

With `--sql`, every statement psycopg executes and every transaction it commits is a `sql` span, named by its
statement with literal lists elided and by the span it ran inside. `sql` lists the statements run inside
`invoke`, `fetch` and `record`, by total time, with their tails. ddir runs make no SQL.
"""

from __future__ import annotations

import argparse
import asyncio
import importlib
import json
import os
import re
import statistics
import subprocess
import sys
import tempfile
import time
from collections import Counter
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))  # The examples package is not installed.

from opentelemetry import trace  # noqa: E402
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider  # noqa: E402
from opentelemetry.sdk.trace.export import SimpleSpanProcessor  # noqa: E402
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter  # noqa: E402

WORKFLOWS = ROOT / "examples" / "workflows"
SCENARIOS = ROOT / "tests" / "scenarios"
NAMES = ("round", "body", "fetch", "record")
SPANS_FILE = "ROUND_PROFILE_SPANS"  # Where the pytest plugin writes the spans of its run, one JSON per line.
SQL_FLAG = "ROUND_PROFILE_SQL"  # Set to time every SQL statement and commit as a `sql` span.
TAILS = ("fetch", "record", "invoke", "round")
SQL_WITHIN = ("invoke", "fetch", "record")

# A span as profiled: its name, its duration in ms, and its attributes without the `mz_workflows.` prefix.
type Span = tuple[str, float, dict[str, Any]]


def _record(span: ReadableSpan) -> Span:
    attrs = {k.removeprefix("mz_workflows."): v for k, v in (span.attributes or {}).items()}
    attrs["t0"] = (span.start_time or 0) / 1e6  # Start, in ms since the epoch.
    return span.name, ((span.end_time or 0) - (span.start_time or 0)) / 1e6, attrs


def _exporter() -> InMemorySpanExporter:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    trace.set_tracer_provider(provider)
    if os.environ.get(SQL_FLAG):
        _trace_sql()
    return exporter


def _statement(query: Any) -> str:
    """A statement's text with literal lists and VALUES rows elided, so repeats of it share one name."""
    text = query if isinstance(query, str) else str(getattr(query, "_obj", query))
    text = re.sub(r"\s+", " ", text).strip()
    text = re.sub(r"IN \((%s, )*%s\)", "IN (...)", text)
    text = re.sub(r"VALUES \(.*", "VALUES ...", text)
    return text[:110]


def _trace_sql() -> None:
    """Wraps psycopg's async `execute` and transaction commit in `sql` spans naming the statement and the span
    they ran inside."""
    import psycopg

    tracer = trace.get_tracer("round_profile")

    def within() -> str:
        current = trace.get_current_span()
        return getattr(current, "name", "") or ""

    execute = psycopg.AsyncConnection.execute

    async def traced_execute(self: Any, query: Any, *args: Any, **kwargs: Any) -> Any:
        with tracer.start_as_current_span("sql", attributes={"stmt": _statement(query), "within": within()}):
            return await execute(self, query, *args, **kwargs)

    aexit = psycopg.AsyncTransaction.__aexit__

    async def traced_aexit(self: Any, exc_type: Any, exc_val: Any, exc_tb: Any) -> Any:
        stmt = "COMMIT" if exc_type is None else "ROLLBACK"
        with tracer.start_as_current_span("sql", attributes={"stmt": stmt, "within": within()}):
            return await aexit(self, exc_type, exc_val, exc_tb)

    psycopg.AsyncConnection.execute = traced_execute  # type: ignore[method-assign]
    psycopg.AsyncTransaction.__aexit__ = traced_aexit  # type: ignore[method-assign]


def _tail(ds: list[float]) -> dict[str, float]:
    ds = sorted(ds)

    def q(p: float) -> float:
        return round(ds[min(len(ds) - 1, int(p * len(ds)))], 1)

    return {
        "p50": q(0.5),
        "p90": q(0.9),
        "p99": q(0.99),
        "max": round(ds[-1], 1),
        "mean": round(statistics.fmean(ds), 1),
    }


def _sql(spans: list[Span]) -> list[dict[str, Any]]:
    """The statements run inside `invoke`, `fetch` and `record`, by total time."""
    by: dict[tuple[str, str], list[float]] = {}
    for name, d, a in spans:
        if name == "sql" and a.get("within") in SQL_WITHIN:
            by.setdefault((a["within"], a["stmt"]), []).append(d)
    rows = [
        {"within": w, "stmt": st, "n": len(ds), "total_ms": round(sum(ds)), **_tail(ds)} for (w, st), ds in by.items()
    ]
    return sorted(rows, key=lambda r: -r["total_ms"])


def summarize(spans: list[Span]) -> dict[str, Any]:
    by: dict[str, list[Span]] = {}
    for s in spans:
        by.setdefault(s[0], []).append(s)
    invokes, rounds = by.get("invoke", []), by.get("round", [])
    runs = sum(int(a.get("runs") or 0) for _, _, a in invokes)
    needs = sum(1 for _, _, a in rounds if a.get("status") == "needs")
    keys = [int(a.get("keys") or 0) for _, _, a in rounds]
    ms = {name: round(sum(d for _, d, _ in by.get(name, [])), 1) for name in NAMES}
    ms["transport"] = round(ms["round"] - ms["body"], 1)
    return {
        "invocations": len(invokes),
        "runs": runs,
        "rounds": len(rounds),
        "rounds_per_run": round(len(rounds) / runs, 2) if runs else None,
        "needs_share": round(needs / len(rounds), 3) if rounds else None,
        "rounds_histogram": dict(sorted(Counter(int(a.get("rounds") or 0) for _, _, a in invokes).items())),
        "ms": ms,
        "median_ms": {n: round(statistics.median(d for _, d, _ in by[n]), 2) for n in NAMES if by.get(n)},
        "count": {name: len(by.get(name, [])) for name in NAMES},
        "snapshot_keys": {"mean": round(statistics.fmean(keys), 1) if keys else 0, "max": max(keys, default=0)},
        "tail_ms": {n: _tail([d for _, d, _ in by[n]]) for n in TAILS if by.get(n)},
        "sql": _sql(spans),
    }


def _print(name: str, s: dict[str, Any]) -> None:
    if "error" in s:
        print(f"{name:<28} failed: {s['error']}", flush=True)
        return
    print(
        f"{name:<28} invocations {s['invocations']:>5}  runs {s['runs']:>5}  rounds/run {s['rounds_per_run']}  "
        f"needs {s['needs_share']}  histogram {s['rounds_histogram']}\n"
        f"{'':<28} ms {s['ms']}\n{'':<28} median_ms {s['median_ms']}  count {s['count']}",
        flush=True,
    )


def _print_tails(name: str, s: dict[str, Any]) -> None:
    if "error" in s:
        return
    print(f"\n{name}: tails (ms)")
    for n, t in s["tail_ms"].items():
        print(f"  {n:<8} {t}")
    if s["sql"]:
        print(f"  {'within':<7} {'n':>5} {'total':>7} {'p50':>6} {'p90':>6} {'p99':>7} {'max':>7}  statement")
        for r in s["sql"][:20]:
            print(
                f"  {r['within']:<7} {r['n']:>5} {r['total_ms']:>7} {r['p50']:>6} {r['p90']:>6} {r['p99']:>7}"
                f" {r['max']:>7}  {r['stmt']}"
            )


def demos(names: list[str], time_scale: float) -> dict[str, Any]:
    """Runs each demo in this process and summarizes its spans, with every demo's spans as `total`."""
    exporter = _exporter()
    results: dict[str, Any] = {}
    every: list[Span] = []
    for name in names:
        demo = importlib.import_module(f"examples.workflows.{name}.demo")
        exporter.clear()
        try:
            asyncio.run(demo.run(quiet=True, time_scale=getattr(demo, "TEST_TIME_SCALE", time_scale)))
        except Exception as e:  # noqa: BLE001 - one demo's failure is reported and the others still run
            results[name] = {"error": f"{type(e).__name__}: {e}"}
        else:
            spans = [_record(s) for s in exporter.get_finished_spans()]
            every += spans
            results[name] = summarize(spans)
        _print(name, results[name])
    results["total"] = summarize(every)
    return results


def scenarios(engines: list[str]) -> dict[str, Any]:
    """Runs each scenario file under pytest once per engine, in a process of its own, and summarizes its
    spans, with every file's spans per engine as `total:<engine>`. A file whose tests fail is still
    summarized, with its pytest exit code as `exit`."""
    results: dict[str, Any] = {}
    files = sorted(SCENARIOS.glob("test_*.py"))
    for engine in engines:
        every: list[Span] = []
        for f in files:
            with tempfile.NamedTemporaryFile(suffix=".jsonl", delete=False) as out:
                path = Path(out.name)
            started = time.monotonic()
            done = subprocess.run(
                [sys.executable, "-m", "pytest", str(f), "-q", "-p", "scripts.round_profile", "-k", engine],
                cwd=ROOT,
                env={**os.environ, SPANS_FILE: str(path), "MZ_REQUIRED": "1"},
                capture_output=True,
                text=True,
            )
            spans: list[Span] = [tuple(json.loads(line)) for line in path.read_text().splitlines()]  # type: ignore[misc]
            path.unlink()
            every += spans
            key = f"{engine}:{f.stem}"
            results[key] = summarize(spans)
            results[key]["seconds"] = round(time.monotonic() - started, 1)
            if done.returncode != 0:
                results[key]["exit"] = done.returncode
                print(done.stdout[-2000:], flush=True)
            _print(key, results[key])
        results[f"total:{engine}"] = summarize(every)
    return results


def pytest_configure(config: Any) -> None:
    """As a pytest plugin: collects every span of the run when $ROUND_PROFILE_SPANS names a file."""
    if os.environ.get(SPANS_FILE):
        config._round_profile = _exporter()


def pytest_sessionfinish(session: Any) -> None:
    """As a pytest plugin: writes the run's spans to $ROUND_PROFILE_SPANS, one JSON array per line."""
    exporter = getattr(session.config, "_round_profile", None)
    if exporter is not None:
        lines = [json.dumps(_record(s)) for s in exporter.get_finished_spans()]
        Path(os.environ[SPANS_FILE]).write_text("".join(f"{line}\n" for line in lines))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("demos", nargs="*", help="demo names under examples/workflows (default: all)")
    parser.add_argument("--time-scale", type=float, default=10, help="demos: how much faster time passes")
    parser.add_argument("--scenarios", action="store_true", help="run tests/scenarios instead of the demos")
    parser.add_argument("--engine", choices=["materialize", "ddir", "both"], default="both", help="scenarios only")
    parser.add_argument("--out", type=Path, help="also write the results as JSON")
    parser.add_argument("--sql", action="store_true", help="also time each SQL statement and commit")
    args = parser.parse_args()
    if args.sql:
        os.environ[SQL_FLAG] = "1"

    if args.scenarios:
        results = scenarios(["materialize", "ddir"] if args.engine == "both" else [args.engine])
        totals = {k: v for k, v in results.items() if k.startswith("total:")}
    else:
        results = demos(args.demos or sorted(p.parent.name for p in WORKFLOWS.glob("*/demo.py")), args.time_scale)
        totals = {"total": results["total"]}
    print()
    for name, total in totals.items():
        _print(name, total)
        _print_tails(name, total)
    if args.out:
        args.out.write_text(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
