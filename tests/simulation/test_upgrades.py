"""Generate deployment histories against the runtime's deployment and activation checks."""

from dataclasses import dataclass
from functools import cached_property
from random import Random
from typing import cast

import psycopg
import pytest
from pydantic import BaseModel

from mz_workflows import ActionCtx, App, Ctx
from mz_workflows_contracts import application_id
from mz_workflows_runtime.deployment import DeployError, activate, deploy


class Request(BaseModel):
    id: str
    group: str


@dataclass(frozen=True)
class Build:
    version: int
    handler: str
    resend: bool
    change: str = ""

    @cached_property
    def artifact(self):
        app = App(f"release-{self.version}")
        requests = app.view("app.requests", "group" if self.change == "key" else "id", Request)
        if self.change == "view":
            app.view("app.extra", "id", Request)
        actions = []
        if self.handler != "absent":

            @app.action(key="group" if self.change == "action" else "id", idempotent=self.resend)
            async def ship(ctx: ActionCtx, row: Request) -> str:
                return row.id

            if self.handler == "full":

                @ship.compensate
                async def cancel(ctx: ActionCtx, receipt: str) -> None:
                    pass

            actions.append(ship)

        @app.workflow(over=requests, commit=actions)
        async def fulfil(ctx: Ctx, row: Request) -> str:
            return row.id

        return app.build_artifact()

    @property
    def key(self):
        return application_id(self.artifact)


class Rows(list):
    def fetchall(self):
        return self


class Catalog:
    """A synchronous deployment catalog. Only the query results are simulated."""

    autocommit = True

    def __init__(self, first: Build):
        self.active = first.key
        self.artifacts = {first.key: first.artifact}
        self.workers = 0
        self.pending = []

    def execute(self, query, args: tuple = ()):
        if query.startswith("SELECT fingerprint, artifact"):
            return Rows(self.artifacts.items())
        if query.startswith("SELECT fingerprint FROM mw.installed"):
            return Rows([(self.active,)])
        if "mw.confirmed" in query:
            return Rows(self.pending)
        if "information_schema.tables" in query:
            return Rows([(1,)])
        if query.startswith("SELECT workers"):
            return Rows([(self.workers,)])
        if query.startswith("INSERT INTO deployment"):
            artifact, key = args
            self.artifacts[key] = artifact
        elif query.startswith("INSERT INTO activations"):
            self.active = args[0]
        elif not query.startswith(("SET search_path", "DELETE FROM ")):
            raise AssertionError(query)


@pytest.mark.parametrize("seed", range(32))
def test_deployment_history(seed):
    rng = Random(seed)
    active = Build(0, "full", True)
    known = [active]
    catalog = Catalog(active)
    db = cast(psycopg.Connection, catalog)
    for step in range(40):
        switch = rng.randrange(2)
        if switch:
            candidate = rng.choice(known)
        else:
            handler = rng.choice(["full", "plain", "absent"])
            change = rng.choice(["", "", "", "key", "view"] + ([] if handler == "absent" else ["action"]))
            candidate = Build(rng.randrange(1, 5), handler, handler != "absent" and rng.choice([True, False]), change)
        # A rollback cannot make calls resendable once a build has issued them without that promise.
        unsafe = candidate.resend and any(b.handler != "absent" and not b.resend for b in known)
        force = rng.randrange(4) == 0
        catalog.workers = rng.randrange(3)
        catalog.pending = []
        if active.handler != "absent" and rng.randrange(3):
            catalog.pending = [("ship", rng.choice(["commit", "unknown"]), rng.randint(1, 5))]
        if switch:
            needs_handler = any(kind == "unknown" or active.handler == "full" for _, kind, _ in catalog.pending)
            orphan = needs_handler and (
                candidate.handler == "absent" or (catalog.pending[0][1] == "commit" and candidate.handler != "full")
            )
            permitted = candidate == active or (not unsafe and (force or (catalog.workers > 0 and not orphan)))
        else:
            permitted = candidate in known or (not candidate.change and not unsafe)
        try:
            if switch:
                activate(db, candidate.key, force=force)
            else:
                assert deploy(db, candidate.artifact) == candidate.key
        except DeployError:
            accepted = False
        else:
            accepted = True
        assert accepted == permitted, (seed, step, active, candidate, switch, force, catalog.pending, catalog.workers)
        if permitted:
            if switch:
                active = candidate
            elif candidate not in known:
                known.append(candidate)
        assert catalog.active == active.key
        assert catalog.artifacts == {b.key: b.artifact for b in known}
