from inspect import unwrap
from unittest.mock import Mock

import pytest

from tests import conftest


def test_session_only_checks_connectivity(monkeypatch: pytest.MonkeyPatch) -> None:
    connect = Mock()
    monkeypatch.setattr(conftest.psycopg, "connect", connect)
    assert unwrap(conftest.mz)() == conftest.MZ_URL
    connect.assert_called_once_with(conftest.MZ_URL, connect_timeout=3)
    connect.return_value.execute.assert_not_called()
    connect.return_value.close.assert_called_once_with()
