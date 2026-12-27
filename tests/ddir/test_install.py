"""An artifact is all that crosses into the database, and all that the runtime reads back."""

import asyncio

import psycopg
import pytest
from google.protobuf.json_format import ParseDict
from psycopg.conninfo import make_conninfo

from mz_workflows_contracts import application_id, encode_application
from mz_workflows_contracts.application_pb2 import Application
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_runtime.deployment import install, installed, prepare
from mz_workflows_runtime.prefix import connect
from tests.reference.db import scratch

ARTIFACT = encode_application(
    ParseDict(
        {
            "version": 1,
            "build": "one",
            "views": [
                {
                    "name": "app.orders",
                    "key_column": "id",
                    "row": {"root": {"record": {"fields": [{"name": "units", "type": {"integer": {}}}]}}},
                    "live_fields": ["units"],
                }
            ],
            "functions": [
                {"name": "ship", "workflow": {"over": "app.orders"}, "result": {"root": {"text": {}}}},
            ],
            "pools": [{"name": "slots", "fixed": 2}],
        },
        Application(),
    )
)


def read(mz, db):
    async def run():
        async with await connect(make_conninfo(mz, dbname=db.info.dbname)) as conn:
            return await installed(conn)

    return asyncio.run(run())


def test_install_reads_back_the_same_application(mz):
    with scratch(mz) as db:
        db.execute("CREATE SCHEMA app")
        with pytest.raises(psycopg.Error):
            install(db, ARTIFACT)
        with pytest.raises(ProtocolError, match="no application"):
            read(mz, db)
        db.execute("CREATE TABLE app.orders (id text, units int)")
        install(db, ARTIFACT)
        # The failed attempt left nothing behind that would count twice.
        assert db.execute("SELECT * FROM mw.pools").fetchall() == [("slots", 2, False)]
        assert db.execute("SELECT * FROM mw.live_fields").fetchall() == [
            (application_id(ARTIFACT), "app.orders", "units")
        ]
        assert [build.fingerprint for build in read(mz, db)] == [application_id(ARTIFACT)]
        with pytest.raises(psycopg.Error):
            install(db, ARTIFACT)
        db.execute("UPDATE mw.deployment SET fingerprint = 'other'")
        with pytest.raises(ProtocolError, match="fingerprint"):
            read(mz, db)


def test_a_view_can_read_what_the_runtime_publishes(mz):
    with scratch(mz) as db:
        db.execute("CREATE SCHEMA app")
        prepare(db)
        db.execute("CREATE VIEW app.orders AS SELECT row_key AS id, 1 AS units FROM mw.final_outputs")
        install(db, ARTIFACT)
        [build] = read(mz, db)
        assert build.functions.keys() == {"ship"}
