"""How the core ends a request or a session early."""

from typing import Any

from mz_workflows_host import host_pb2 as pb  # ty: ignore[import-not-found]


class RequestRejected(Exception):
    """The core refused a request and nothing changed. The callback can catch this and go on."""

    def __init__(self, rejected: pb.Rejected):
        self.code, self.message = rejected.code, rejected.message
        super().__init__(f"{_name(pb.Rejected.Code, rejected.code)}: {rejected.message}")


class SessionClosed(Exception):
    """The core ended the session."""

    def __init__(self, closed: pb.Closed):
        self.code = closed.code if closed.code in pb.Closed.Code.values() else pb.Closed.CODE_INTERNAL
        super().__init__(f"{_name(pb.Closed.Code, self.code)}: {closed.message}")


def _name(codes: Any, code: int) -> str:
    return codes.Name(code) if code in codes.values() else str(code)
