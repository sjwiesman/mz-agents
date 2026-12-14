"""A tentative winner can lose before its epoch closes."""

import psycopg

from scripts.epoch_bench import submit
from tests.reference.db import scratch


def test_closed_epoch(mz):
    with scratch(mz, "occ.sql") as a, psycopg.connect(mz, dbname=a.info.dbname, autocommit=True) as b:
        submit(b, 1, 2, [(1, "seat", None, "b", True), (1, "cash", None, "spent", True)])
        assert a.execute("SELECT accepted FROM decisions").fetchall() == [(True,)]
        assert not a.execute("SELECT * FROM finalized").fetchall()

        # This earlier writer displaces b. The lost purchase cannot consume
        # cash. A read-only dependency on the winning seat allows tx 2.
        submit(a, 1, 1, [(1, "seat", None, "a", True)])
        assert b.execute("SELECT producer FROM finalized").fetchall() == [(1,)]
        submit(b, 2, 2, [(2, "seat", "a", None, False), (2, "cash", None, "spent", True)])
        assert a.execute("SELECT sealed FROM frontier").fetchone() == (1,)
        submit(a, 2, 1, [])
        assert a.execute("SELECT epoch,producer FROM finalized ORDER BY epoch").fetchall() == [(1, 1), (2, 2)]
        submit(b, 3, 2, [(1, "seat", None, "late", True)])
        submit(a, 3, 1, [])
        assert a.execute("SELECT epoch,producer FROM finalized ORDER BY epoch").fetchall() == [(1, 1), (2, 2)]
