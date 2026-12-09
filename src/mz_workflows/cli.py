"""The `mz-workflows` command line.

    mz-workflows manifest module:ENDPOINT [--out FILE]
    mz-workflows sql      [--part tables|views|maintenance|all] TARGET...
    mz-workflows deploy   [--url URL] [--schema agents] [--replace] TARGET...
    mz-workflows retire   [--url URL] [--schema agents] [--force] CODE_VERSION
    mz-workflows maintain [--url URL] [--schema agents] [--retention-days N]
    mz-workflows export   [--url URL] [--schema agents] --since TIME [--out FILE]
    mz-workflows reset    [--url URL] [--schema agents] --yes
    mz-workflows stop     [--url URL] [--schema agents] WORKFLOW KEY
    mz-workflows decide   [--url URL] [--schema agents] EFFECT_ID reissue|done|abandon --by NAME
                       [--result JSON] [--note TEXT]
    mz-workflows why      [--url URL] [--schema agents] WORKFLOW CASE
    mz-workflows rollout  plan|apply [--url URL] [--schema agents] WORKFLOW --to VERSION ...
    mz-workflows run      [--url URL] [--schema agents] [--listen HOST:PORT]
    mz-workflows serve    module:ENDPOINT --runtime URL [--token T] [--workers auto|N]
    mz-workflows dev      module:ENDPOINT [--url URL] [--schema agents] [--port P]

A TARGET is `module:ENDPOINT`, imported with the working directory on the path, or a
manifest JSON file as `mz-workflows manifest` writes it. `deploy` records the manifests
in the engine, `run` reads them from there and listens for workers, and `serve` connects
worker processes to a runtime, one per core by default. --url defaults to $MZ_URL. For
`dev` it falls back to a local Materialize on port 16875. The token workers present defaults to $MZ_WORKFLOWS_TOKEN.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import timedelta
from pathlib import Path

from mz_workflows.protocol import Manifest
from mz_workflows.runtime.deploy import DEFAULT_SCHEMA

TOKEN_ENV = "MZ_WORKFLOWS_TOKEN"
DEFAULT_LISTEN = "127.0.0.1:8766"


def load_manifest(source: str) -> Manifest:
    """Reads a manifest from a `module:ENDPOINT` target, a manifest JSON file, or a protocol fixture file
    of kind "manifest"."""
    if not Path(source).is_file() and ":" in source and not source.endswith(".json"):
        return _endpoint(source).manifest()
    doc = json.loads(Path(source).read_text())
    if doc.get("kind") == "manifest":  # A protocol fixture file.
        doc = doc["manifest"]
    return Manifest.model_validate(doc)


def _connect(args: argparse.Namespace):
    import psycopg

    if not args.url:
        sys.exit("error: pass --url or set MZ_URL")
    return psycopg.connect(args.url, autocommit=True)


def cmd_manifest(args: argparse.Namespace) -> None:
    text = json.dumps(_endpoint(args.target).manifest().model_dump(mode="json", by_alias=True), indent=2)
    if args.out is None:
        print(text)
    else:
        Path(args.out).write_text(text + "\n")


def cmd_sql(args: argparse.Namespace) -> None:
    from mz_workflows.runtime.schema import EngineSchema, SchemaError

    try:
        engine = EngineSchema.from_manifests([load_manifest(m) for m in args.manifests])
    except SchemaError as e:
        sys.exit(f"error: {e}")
    parts = {"tables": engine.tables_sql, "views": engine.views_sql, "maintenance": engine.maintenance_sql}
    chosen = list(parts) if args.part == "all" else [args.part]
    print("\n".join(parts[p]() for p in chosen))


def cmd_deploy(args: argparse.Namespace) -> None:
    from mz_workflows.runtime.deploy import deploy, deployed, engine_views
    from mz_workflows.runtime.schema import SchemaError

    manifests = [load_manifest(m) for m in args.manifests]
    with _connect(args) as conn:
        try:
            engine = deploy(conn, manifests, args.schema, replace=args.replace)
        except SchemaError as e:
            sys.exit(f"error: {e}")
        n = len(engine_views(conn, args.schema))
        versions = [d.manifest.code_version for d in deployed(conn, args.schema)]
    print(
        f"deployed {len(engine.workflows)} workflows, {len(engine.relations)} relations, {n} views into "
        f"{args.schema}; code versions deployed: {', '.join(versions)}. Restart the runtime to load them"
    )


def cmd_retire(args: argparse.Namespace) -> None:
    from mz_workflows.runtime.deploy import RetireRefused, retire

    with _connect(args) as conn:
        try:
            uses = retire(conn, args.code_version, args.schema, force=args.force)
        except (RetireRefused, LookupError) as e:
            sys.exit(f"error: {e}")
    left = ", ".join(f"{n} {what}{'s' if n != 1 else ''}" for what, n in sorted(uses.items()))
    print(
        f"retired {args.code_version}"
        + (f", still named by {left}: its cases park until a rollout moves them" if left else "")
        + ". Restart the runtime to load the deployed set"
    )


def cmd_maintain(args: argparse.Namespace) -> None:
    from mz_workflows.runtime.deploy import maintain

    with _connect(args) as conn:
        maintain(conn, args.schema, timedelta(days=args.retention_days))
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
            )
        except (RolloutRefused, ValueError) as e:
            sys.exit(f"error: {e}")
    if plan is not None:
        print(plan)
    if args.action == "apply":
        print(f"rolled {args.workflow} out to {args.to}" + (f" for {args.canary}% of cases" if args.canary else ""))


def _endpoint(target: str):
    from mz_workflows.sdk.endpoint import load_endpoint

    try:
        return load_endpoint(target)
    except ValueError as e:
        sys.exit(f"error: {e}")


def cmd_serve(args: argparse.Namespace) -> None:
    import logging

    from mz_workflows.sdk.supervisor import parse_workers, supervise

    logging.basicConfig(level=args.log_level.upper(), format="%(asctime)s %(levelname)s %(message)s")
    try:
        workers = parse_workers(args.workers)
        print(
            f"serving {args.target} to the runtime at {args.runtime} with {workers} worker"
            + ("" if workers == 1 else "s"),
            flush=True,
        )
        status = supervise(
            args.target,
            runtime=args.runtime,
            workers=workers,
            token=args.token,
            insecure=args.insecure,
            switch_interval=args.switch_interval,
            log_level=args.log_level,
        )
    except ValueError as e:
        sys.exit(f"error: {e}")
    if status:
        sys.exit(status)


def _listen(text: str) -> tuple[str, int]:
    host, _, port = text.rpartition(":")
    if not host or not port.isdigit():
        sys.exit(f"error: --listen takes HOST:PORT, not {text!r}")
    return host.strip("[]"), int(port)


def cmd_run(args: argparse.Namespace) -> None:
    import asyncio
    import logging
    import ssl

    from mz_workflows.runtime.deploy import NotDeployed
    from mz_workflows.runtime.runtime import Runtime, RuntimeConfig

    if not args.url:
        sys.exit("error: pass --url or set MZ_URL")
    logging.basicConfig(level=args.log_level.upper(), format="%(asctime)s %(levelname)s %(message)s")
    tls = None
    if args.tls_cert:
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(args.tls_cert, args.tls_key)
    config = RuntimeConfig(
        url=args.url,
        schema=args.schema,
        listen=_listen(args.listen),
        token=os.environ.get(TOKEN_ENV),
        tls=tls,
        invoke_concurrency=args.invoke_concurrency,
        invoke_headroom=args.invoke_headroom,
        call_concurrency=args.call_concurrency,
        effect_concurrency=args.effect_concurrency,
        seal_concurrency=args.seal_concurrency,
    )
    try:
        asyncio.run(Runtime(config).run())
    except (NotDeployed, ValueError) as e:
        sys.exit(f"error: {e}")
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

    def ready(runtime_url: str) -> None:
        print(
            f"serving {[w.name for w in endpoint.workflows]} to the runtime at {runtime_url}, engine in schema "
            f"{args.schema} of {url}",
            flush=True,
        )

    try:
        asyncio.run(
            run_dev(
                endpoint,
                url=url,
                schema=args.schema,
                port=args.port,
                token=os.environ.get(TOKEN_ENV),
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
            p.add_argument("manifests", nargs="+", metavar="TARGET", help="module:ENDPOINT or a manifest JSON file")

    p = sub.add_parser("manifest", help="print the manifest of an SDK endpoint as JSON, for a deploy from CI")
    p.add_argument("target", metavar="module:ENDPOINT")
    p.add_argument("--out", metavar="FILE", help="write to FILE instead of standard output")
    p.set_defaults(fn=cmd_manifest)

    p = sub.add_parser("sql", help="print the engine SQL for the given manifests")
    p.add_argument("--part", choices=["tables", "views", "maintenance", "all"], default="all")
    common(p, db=False)
    p.set_defaults(fn=cmd_sql)

    p = sub.add_parser("deploy", help="create or update the engine, adding the given code versions to those deployed")
    common(p)
    p.add_argument("--replace", action="store_true", help="deploy exactly the given code versions, dropping the others")
    p.set_defaults(fn=cmd_deploy)

    p = sub.add_parser("retire", help="remove a code version from the deployed set")
    common(p, manifests=False)
    p.add_argument("code_version", metavar="CODE_VERSION")
    p.add_argument(
        "--force",
        action="store_true",
        help="retire it even while rollouts, cases, effects or calls name it: its cases park, and nothing is undone",
    )
    p.set_defaults(fn=cmd_retire)

    p = sub.add_parser("maintain", help="run the maintenance once: deletes, and archiving of sealed cases")
    common(p, manifests=False)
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
        q.add_argument(
            "--endpoint",
            metavar="module:ENDPOINT",
            help="the code of VERSION, imported and run in this process to plan; it must be the build deployed",
        )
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

    from mz_workflows.sdk.worker import SWITCH_INTERVAL

    p = sub.add_parser("serve", help="connect worker processes serving an SDK endpoint to a runtime")
    p.add_argument("target", metavar="module:ENDPOINT")
    p.add_argument(
        "--runtime", required=True, metavar="URL", help="where the runtime listens: ws://host:port or wss://"
    )
    p.add_argument("--token", default=None, help=f"the runtime's bearer token (default: ${TOKEN_ENV})")
    p.add_argument(
        "--insecure",
        action="store_true",
        help="allow ws:// to a host that is not loopback, and do not verify a wss:// certificate",
    )
    p.add_argument(
        "--workers",
        default="auto",
        metavar="auto|N",
        help="worker processes, each with its own connection (default auto: one per core this process may use)",
    )
    p.add_argument(
        "--switch-interval",
        type=float,
        default=SWITCH_INTERVAL,
        metavar="SECONDS",
        help=f"each worker's Python thread switch interval (default {SWITCH_INTERVAL})",
    )
    p.add_argument("--log-level", default="info")
    p.set_defaults(fn=cmd_serve)

    p = sub.add_parser("run", help=f"run the runtime: workers connect to it (token from ${TOKEN_ENV})")
    common(p, manifests=False)
    p.add_argument(
        "--listen",
        default=DEFAULT_LISTEN,
        metavar="HOST:PORT",
        help=f"where workers connect (default {DEFAULT_LISTEN}); a host that is not loopback needs a token",
    )
    p.add_argument("--tls-cert", metavar="FILE", help="serve wss:// with this certificate chain")
    p.add_argument("--tls-key", metavar="FILE", help="the certificate's private key")
    p.add_argument("--invoke-concurrency", type=int, default=16, help="invocations in flight across all workers")
    p.add_argument(
        "--invoke-headroom",
        type=int,
        default=2,
        help="invocations kept in flight on a worker beyond what its bodies' waits call for",
    )
    p.add_argument("--call-concurrency", type=int, default=128, help="observations in flight on one worker")
    p.add_argument("--effect-concurrency", type=int, default=32, help="effects in flight on one worker")
    p.add_argument("--seal-concurrency", type=int, default=16, help="seals in flight")
    p.add_argument("--log-level", default="info")
    p.set_defaults(fn=cmd_run)

    p = sub.add_parser("dev", help="deploy, run the runtime and connect a worker to it in one process")
    common(p, manifests=False)
    p.add_argument("target", metavar="module:ENDPOINT")
    p.add_argument("--port", type=int, default=0, help="the port the runtime listens on (default: a free one)")
    p.add_argument("--log-level", default="warning")
    p.set_defaults(fn=cmd_dev)

    args = parser.parse_args(argv)
    args.fn(args)


if __name__ == "__main__":
    main()
