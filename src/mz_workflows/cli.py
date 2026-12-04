"""The `mz-workflows` command line.

    mz-workflows sql      [--part tables|views|maintenance|all] MANIFEST...
    mz-workflows deploy   [--url URL] [--schema agents] MANIFEST...
    mz-workflows maintain [--url URL] [--schema agents] [--retention-days N] MANIFEST...
    mz-workflows export   [--url URL] [--schema agents] --since TIME [--out FILE]
    mz-workflows reset    [--url URL] [--schema agents] --yes
    mz-workflows stop     [--url URL] [--schema agents] WORKFLOW KEY
    mz-workflows decide   [--url URL] [--schema agents] EFFECT_ID reissue|done|abandon --by NAME
                       [--result JSON] [--note TEXT]
    mz-workflows why      [--url URL] [--schema agents] WORKFLOW CASE
    mz-workflows rollout  plan|apply [--url URL] [--schema agents] WORKFLOW --to VERSION ...
    mz-workflows serve    module:ENDPOINT [--host H] [--port P]
    mz-workflows run      [--url URL] [--schema agents] --endpoint URL... [--deploy]
    mz-workflows dev      module:ENDPOINT [--url URL] [--schema agents] [--port P]

A MANIFEST is a JSON file or an SDK endpoint URL (its /manifest is fetched).
--url defaults to $MZ_URL. For `dev` it falls back to a local Materialize on
port 16875.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.request
from datetime import timedelta
from pathlib import Path

from mz_workflows.protocol import PROTOCOL_HEADER, PROTOCOL_VERSION, Manifest
from mz_workflows.runtime.deploy import DEFAULT_SCHEMA


def load_manifest(source: str) -> Manifest:
    """Reads a manifest from an endpoint URL (sending $MZ_WORKFLOWS_SECRET as a bearer token if set), a manifest
    JSON file, or a protocol fixture file of kind "manifest"."""
    if source.startswith(("http://", "https://")):
        req = urllib.request.Request(source.rstrip("/") + "/manifest", headers={PROTOCOL_HEADER: str(PROTOCOL_VERSION)})
        if token := os.environ.get("MZ_WORKFLOWS_SECRET"):
            req.add_header("Authorization", f"Bearer {token}")
        with urllib.request.urlopen(req, timeout=10) as resp:
            doc = json.load(resp)
    else:
        doc = json.loads(Path(source).read_text())
        if doc.get("kind") == "manifest":  # A protocol fixture file.
            doc = doc["response"]
    return Manifest.model_validate(doc)


def _engine(args: argparse.Namespace):
    from mz_workflows.runtime.schema import EngineSchema

    return EngineSchema.from_manifests([load_manifest(m) for m in args.manifests])


def _connect(args: argparse.Namespace):
    import psycopg

    if not args.url:
        sys.exit("error: pass --url or set MZ_URL")
    return psycopg.connect(args.url, autocommit=True)


def cmd_sql(args: argparse.Namespace) -> None:
    engine = _engine(args)
    parts = {"tables": engine.tables_sql, "views": engine.views_sql, "maintenance": engine.maintenance_sql}
    chosen = list(parts) if args.part == "all" else [args.part]
    print("\n".join(parts[p]() for p in chosen))


def cmd_deploy(args: argparse.Namespace) -> None:
    from mz_workflows.runtime.deploy import deploy, engine_views

    engine = _engine(args)
    with _connect(args) as conn:
        deploy(conn, engine, args.schema)
        n = len(engine_views(conn, args.schema))
    print(
        f"deployed {len(engine.workflows)} workflows, {len(engine.relations)} relations, {n} views into {args.schema}"
    )


def cmd_maintain(args: argparse.Namespace) -> None:
    from mz_workflows.runtime.deploy import maintain

    engine = _engine(args)
    with _connect(args) as conn:
        maintain(conn, engine, args.schema, timedelta(days=args.retention_days))
    print("maintenance done")


def parse_since(text: str) -> int:
    """An instant as epoch milliseconds: digits are epoch milliseconds, anything else an ISO 8601 date or
    time, UTC when it names no zone."""
    from datetime import UTC, datetime

    if text.isdigit():
        return int(text)
    try:
        when = datetime.fromisoformat(text)
    except ValueError:
        sys.exit(f"error: --since takes epoch milliseconds or an ISO 8601 time, not {text!r}")
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    return int(when.timestamp() * 1000)


def cmd_export(args: argparse.Namespace) -> None:
    from mz_workflows.runtime.audit import export

    since = parse_since(args.since)
    with _connect(args) as conn:
        if args.out is None:
            n = export(conn, sys.stdout, since, args.schema)
        else:
            with open(args.out, "w") as out:
                n = export(conn, out, since, args.schema)
    print(f"exported {n} rows", file=sys.stderr)


def cmd_reset(args: argparse.Namespace) -> None:
    from mz_workflows.runtime.deploy import reset

    if not args.yes:
        sys.exit(f"error: reset drops schema {args.schema} and all workflow state; pass --yes")
    with _connect(args) as conn:
        reset(conn, args.schema)
    print(f"dropped schema {args.schema}")


def cmd_stop(args: argparse.Namespace) -> None:
    from mz_workflows.client import Client

    if not args.url:
        sys.exit("error: pass --url or set MZ_URL")
    with Client(args.url, args.schema) as client:
        client.stop(args.workflow, args.key)
    print(f"stopped {args.workflow}/{args.key}")


def cmd_decide(args: argparse.Namespace) -> None:
    from mz_workflows.client import Client

    if not args.url:
        sys.exit("error: pass --url or set MZ_URL")
    try:
        result = None if args.result is None else json.loads(args.result)
    except ValueError as e:
        sys.exit(f"error: --result is not JSON: {e}")
    with Client(args.url, args.schema) as client:
        try:
            client.decide(args.effect_id, args.choice, by=args.by, result=result, note=args.note)
        except ValueError as e:
            sys.exit(f"error: {e}")
    print(f"decided {args.effect_id}: {args.choice}")


def cmd_why(args: argparse.Namespace) -> None:
    from mz_workflows.client import Client

    if not args.url:
        sys.exit("error: pass --url or set MZ_URL")
    with Client(args.url, args.schema) as client:
        print(client.describe(args.workflow, args.case_id))


def cmd_rollout(args: argparse.Namespace) -> None:
    from mz_workflows.client import Client
    from mz_workflows.runtime.rollout import RolloutRefused

    if not args.url:
        sys.exit("error: pass --url or set MZ_URL")
    with Client(args.url, args.schema) as client:
        try:
            plan = client.rollout(
                args.workflow,
                args.to,
                plan=args.action == "plan",
                canary_percent=args.canary,
                drain=args.drain,
                force=getattr(args, "force", False),
                endpoint=args.endpoint,
                secret=os.environ.get("MZ_WORKFLOWS_SECRET"),
            )
        except (RolloutRefused, ValueError) as e:
            sys.exit(f"error: {e}")
    if plan is not None:
        print(plan)
    if args.action == "apply":
        print(f"rolled {args.workflow} out to {args.to}" + (f" for {args.canary}% of cases" if args.canary else ""))


def _endpoint(target: str):
    """Imports `module:ENDPOINT`, with the working directory on sys.path."""
    import importlib

    from mz_workflows.sdk import Endpoint

    module, _, attr = target.partition(":")
    if not attr:
        sys.exit("error: pass module:ENDPOINT, for example examples.workflows.refunds.app:ENDPOINT")
    sys.path.insert(0, os.getcwd())
    endpoint = getattr(importlib.import_module(module), attr)
    if not isinstance(endpoint, Endpoint):
        sys.exit(f"error: {target} is a {type(endpoint).__name__}, not an Endpoint")
    return endpoint


def cmd_serve(args: argparse.Namespace) -> None:
    from mz_workflows.sdk import serve

    endpoint = _endpoint(args.target)
    if secret := os.environ.get("MZ_WORKFLOWS_SECRET"):
        endpoint.secret = secret
    print(
        f"serving {[w.name for w in endpoint.workflows]} at {endpoint.code_version} on http://{args.host}:{args.port}"
    )
    serve(endpoint, host=args.host, port=args.port)


def cmd_run(args: argparse.Namespace) -> None:
    import asyncio
    import logging

    from mz_workflows.runtime.endpoints import EndpointClient
    from mz_workflows.runtime.runtime import Runtime, RuntimeConfig

    if not args.url:
        sys.exit("error: pass --url or set MZ_URL")
    logging.basicConfig(level=args.log_level.upper(), format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)  # One line per request is too much at INFO.
    secret = os.environ.get("MZ_WORKFLOWS_SECRET")
    config = RuntimeConfig(
        url=args.url,
        schema=args.schema,
        deploy=args.deploy,
        invoke_concurrency=args.invoke_concurrency,
        call_concurrency=args.call_concurrency,
        effect_concurrency=args.effect_concurrency,
        seal_concurrency=args.seal_concurrency,
        endpoints=[EndpointClient(u, secret=secret) for u in args.endpoint],
    )
    try:
        asyncio.run(Runtime(config).run())
    except KeyboardInterrupt:
        pass


def cmd_dev(args: argparse.Namespace) -> None:
    import asyncio
    import logging

    from mz_workflows.dev import DEFAULT_URL, Unreachable, check_reachable, run_dev

    url = args.url or DEFAULT_URL
    try:
        check_reachable(url)
    except Unreachable as e:
        sys.exit(f"error: {e}")
    endpoint = _endpoint(args.target)
    logging.basicConfig(level=args.log_level.upper(), format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)

    def ready(endpoint_url: str) -> None:
        print(
            f"serving {[w.name for w in endpoint.workflows]} at {endpoint_url}, engine in schema {args.schema} "
            f"of {url}",
            flush=True,
        )

    try:
        asyncio.run(
            run_dev(
                endpoint,
                url=url,
                schema=args.schema,
                port=args.port,
                secret=os.environ.get("MZ_WORKFLOWS_SECRET"),
                ready=ready,
            )
        )
    except KeyboardInterrupt:
        pass


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="mz-workflows", description="Durable workflows on Materialize")
    sub = parser.add_subparsers(dest="command", required=True)

    def common(p: argparse.ArgumentParser, manifests: bool = True, db: bool = True) -> None:
        if db:
            p.add_argument("--url", default=os.environ.get("MZ_URL"), help="Materialize URL (default: $MZ_URL)")
            p.add_argument("--schema", default=DEFAULT_SCHEMA, help=f"engine schema (default: {DEFAULT_SCHEMA})")
        if manifests:
            p.add_argument("manifests", nargs="+", metavar="MANIFEST", help="manifest JSON file or SDK endpoint URL")

    p = sub.add_parser("sql", help="print the engine SQL for the given manifests")
    p.add_argument("--part", choices=["tables", "views", "maintenance", "all"], default="all")
    common(p, db=False)
    p.set_defaults(fn=cmd_sql)

    p = sub.add_parser("deploy", help="create or update the engine")
    common(p)
    p.set_defaults(fn=cmd_deploy)

    p = sub.add_parser("maintain", help="run the maintenance once: deletes, and archiving of sealed cases")
    common(p)
    p.add_argument(
        "--retention-days",
        type=float,
        default=7.0,
        help="archive a settled case this many days after it sealed (default 7)",
    )
    p.set_defaults(fn=cmd_maintain)

    p = sub.add_parser(
        "export", help="write the runs, intents, outbox rows and seals since a time, hot and archived, as JSON lines"
    )
    common(p, manifests=False)
    p.add_argument(
        "--since",
        required=True,
        metavar="TIME",
        help="epoch milliseconds or an ISO 8601 time (UTC when it names no zone)",
    )
    p.add_argument("--out", metavar="FILE", help="write to FILE instead of standard output")
    p.set_defaults(fn=cmd_export)

    p = sub.add_parser("reset", help="drop the engine schema and all state")
    common(p, manifests=False)
    p.add_argument("--yes", action="store_true", help="confirm dropping all state")
    p.set_defaults(fn=cmd_reset)

    p = sub.add_parser(
        "stop", help="stop a case: it ends as if its row left, and what it maintains and did not commit is undone"
    )
    common(p, manifests=False)
    p.add_argument("workflow", metavar="WORKFLOW")
    p.add_argument("key", metavar="KEY")
    p.set_defaults(fn=cmd_stop)

    p = sub.add_parser("decide", help="record an operator's decision on an unknown effect")
    common(p, manifests=False)
    p.add_argument("effect_id", metavar="EFFECT_ID")
    p.add_argument("choice", choices=["reissue", "done", "abandon"])
    p.add_argument("--by", required=True, metavar="NAME", help="who decides")
    p.add_argument("--result", metavar="JSON", help="with done: what the action would have returned")
    p.add_argument("--note", metavar="TEXT", help="what the target showed, for the record")
    p.set_defaults(fn=cmd_decide)

    p = sub.add_parser("why", help="say where a case stands and what it, and the steps under it, wait for")
    common(p, manifests=False)
    p.add_argument("workflow", metavar="WORKFLOW")
    p.add_argument("case_id", metavar="CASE")
    p.set_defaults(fn=cmd_why)

    p = sub.add_parser("rollout", help="preview or apply moving a workflow's open cases to another code version")
    rollout = p.add_subparsers(dest="action", required=True)
    for action, help_ in (
        ("plan", "show what moving the open cases would change, writing nothing"),
        ("apply", "move the open cases, refusing when that undoes confirmed effects"),
    ):
        q = rollout.add_parser(action, help=help_)
        common(q, manifests=False)
        q.add_argument("workflow", metavar="WORKFLOW")
        q.add_argument("--to", required=True, metavar="VERSION", help="the code version to move to")
        q.add_argument("--endpoint", help="URL of the endpoint serving VERSION (secret from $MZ_WORKFLOWS_SECRET)")
        q.add_argument(
            "--canary",
            type=int,
            default=0,
            metavar="PERCENT",
            help="move only this percent of cases, picked by case ID",
        )
        q.add_argument("--drain", action="store_true", help="cases that have run keep their version")
        if action == "apply":
            q.add_argument("--force", action="store_true", help="apply without planning, even if it undoes work")
        q.set_defaults(fn=cmd_rollout)

    p = sub.add_parser("serve", help="serve an SDK endpoint (secret from $MZ_WORKFLOWS_SECRET)")
    p.add_argument("target", metavar="module:ENDPOINT")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8765)
    p.set_defaults(fn=cmd_serve)

    p = sub.add_parser("run", help="run the runtime against SDK endpoints")
    common(p, manifests=False)
    p.add_argument("--endpoint", action="append", required=True, help="SDK endpoint URL (repeatable)")
    p.add_argument("--deploy", action="store_true", help="deploy the engine from the endpoints' manifests first")
    p.add_argument("--invoke-concurrency", type=int, default=16, help="invocations in flight")
    p.add_argument("--call-concurrency", type=int, default=128, help="observations in flight")
    p.add_argument("--effect-concurrency", type=int, default=32, help="effects in flight")
    p.add_argument("--seal-concurrency", type=int, default=16, help="seals in flight")
    p.add_argument("--log-level", default="info")
    p.set_defaults(fn=cmd_run)

    p = sub.add_parser("dev", help="deploy, serve an SDK endpoint and run the runtime in one process")
    common(p, manifests=False)
    p.add_argument("target", metavar="module:ENDPOINT")
    p.add_argument("--port", type=int, default=0, help="endpoint port (default: a free one)")
    p.add_argument("--log-level", default="warning")
    p.set_defaults(fn=cmd_dev)

    args = parser.parse_args(argv)
    args.fn(args)


if __name__ == "__main__":
    main()
