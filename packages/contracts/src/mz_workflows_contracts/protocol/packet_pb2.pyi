from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class Cause(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    CAUSE_UNSPECIFIED: _ClassVar[Cause]
    CAUSE_LEFT: _ClassVar[Cause]
    CAUSE_REFUSED: _ClassVar[Cause]
    CAUSE_FULL: _ClassVar[Cause]
    CAUSE_FAILED: _ClassVar[Cause]
    CAUSE_EXPIRED: _ClassVar[Cause]
CAUSE_UNSPECIFIED: Cause
CAUSE_LEFT: Cause
CAUSE_REFUSED: Cause
CAUSE_FULL: Cause
CAUSE_FAILED: Cause
CAUSE_EXPIRED: Cause

class Packet(_message.Message):
    __slots__ = ("worker", "open", "data", "credit", "end")
    WORKER_FIELD_NUMBER: _ClassVar[int]
    OPEN_FIELD_NUMBER: _ClassVar[int]
    DATA_FIELD_NUMBER: _ClassVar[int]
    CREDIT_FIELD_NUMBER: _ClassVar[int]
    END_FIELD_NUMBER: _ClassVar[int]
    worker: int
    open: bytes
    data: Data
    credit: int
    end: Ended
    def __init__(self, worker: _Optional[int] = ..., open: _Optional[bytes] = ..., data: _Optional[_Union[Data, _Mapping]] = ..., credit: _Optional[int] = ..., end: _Optional[_Union[Ended, _Mapping]] = ...) -> None: ...

class Data(_message.Message):
    __slots__ = ("piece", "more")
    PIECE_FIELD_NUMBER: _ClassVar[int]
    MORE_FIELD_NUMBER: _ClassVar[int]
    piece: bytes
    more: bool
    def __init__(self, piece: _Optional[bytes] = ..., more: _Optional[bool] = ...) -> None: ...

class Ended(_message.Message):
    __slots__ = ("cause", "reason")
    CAUSE_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    cause: Cause
    reason: str
    def __init__(self, cause: _Optional[_Union[Cause, str]] = ..., reason: _Optional[str] = ...) -> None: ...
