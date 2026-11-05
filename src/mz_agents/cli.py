"""The `mz-agents` command line.

    mz-agents sql      [--part tables|views|maintenance|all] MANIFEST...
    mz-agents deploy   [--url URL] [--schema agents] MANIFEST...
    mz-agents maintain [--url URL] [--schema agents] MANIFEST...
    mz-agents reset    [--url URL] [--schema agents] --yes
    mz-agents serve    module:ENDPOINT [--host H] [--port P]

A MANIFEST is a JSON file or an SDK endpoint URL (its /manifest is fetched).
--url defaults to $MZ_URL.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.request
from pathlib import Path

from mz_agents.protocol import PROTOCOL_HEADER, Manifest
from mz_agents.runtime.deploy import DEFAULT_SCHEMA


def load_manifest(source: str) -> Manifest:
    if source.startswith(("http://", "https://")):
        req = urllib.request.Request(source.rstrip("/") + "/manifest", headers={PROTOCOL_HEADER: "0"})
        if token := os.environ.get("MZ_AGENTS_SECRET"):
            req.add_header("Authorization", f"Bearer {token}")
        with urllib.request.urlopen(req, timeout=10) as resp:
            doc = json.load(resp)
    else:
        doc = json.loads(Path(source).read_text())
        if doc.get("kind") == "manifest":  # A protocol fixture file.
            doc = doc["response"]
    return Manifest.model_validate(doc)


def _engine(args: argparse.Namespace):
    from mz_agents.runtime.schema import EngineSchema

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
    from mz_agents.runtime.deploy import deploy, engine_views

    engine = _engine(args)
    with _connect(args) as conn:
        deploy(conn, engine, args.schema)
        n = len(engine_views(conn, args.schema))
    print(f"deployed {len(engine.workflows)} workflows, {len(engine.relations)} relations, {n} views into {args.schema}")


def cmd_maintain(args: argparse.Namespace) -> None:
    from mz_agents.runtime.deploy import maintain

    engine = _engine(args)
    with _connect(args) as conn:
        maintain(conn, engine, args.schema)
    print("maintenance done")


def cmd_reset(args: argparse.Namespace) -> None:
    from mz_agents.runtime.deploy import reset

    if not args.yes:
        sys.exit(f"error: reset drops schema {args.schema} and all workflow state; pass --yes")
    with _connect(args) as conn:
        reset(conn, args.schema)
    print(f"dropped schema {args.schema}")


def cmd_serve(args: argparse.Namespace) -> None:
    import importlib

    from mz_agents.sdk import Endpoint, serve

    module, _, attr = args.target.partition(":")
    if not attr:
        sys.exit("error: serve takes module:ENDPOINT, for example examples.refunds:ENDPOINT")
    sys.path.insert(0, os.getcwd())
    endpoint = getattr(importlib.import_module(module), attr)
    if not isinstance(endpoint, Endpoint):
        sys.exit(f"error: {args.target} is a {type(endpoint).__name__}, not an Endpoint")
    if secret := os.environ.get("MZ_AGENTS_SECRET"):
        endpoint.secret = secret
    print(f"serving {[w.name for w in endpoint.workflows]} at {endpoint.code_version} on http://{args.host}:{args.port}")
    serve(endpoint, host=args.host, port=args.port)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="mz-agents", description="Durable workflows on Materialize")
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

    p = sub.add_parser("maintain", help="run the maintenance deletes once")
    common(p)
    p.set_defaults(fn=cmd_maintain)

    p = sub.add_parser("reset", help="drop the engine schema and all state")
    common(p, manifests=False)
    p.add_argument("--yes", action="store_true", help="confirm dropping all state")
    p.set_defaults(fn=cmd_reset)

    p = sub.add_parser("serve", help="serve an SDK endpoint (secret from $MZ_AGENTS_SECRET)")
    p.add_argument("target", metavar="module:ENDPOINT")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8765)
    p.set_defaults(fn=cmd_serve)

    args = parser.parse_args(argv)
    args.fn(args)


if __name__ == "__main__":
    main()
