from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class Hello(_message.Message):
    __slots__ = ("manifest",)
    MANIFEST_FIELD_NUMBER: _ClassVar[int]
    manifest: str
    def __init__(self, manifest: _Optional[str] = ...) -> None: ...

class Invoke(_message.Message):
    __slots__ = ("owner", "fn", "args")
    OWNER_FIELD_NUMBER: _ClassVar[int]
    FN_FIELD_NUMBER: _ClassVar[int]
    ARGS_FIELD_NUMBER: _ClassVar[int]
    owner: str
    fn: str
    args: str
    def __init__(self, owner: _Optional[str] = ..., fn: _Optional[str] = ..., args: _Optional[str] = ...) -> None: ...

class Declaration(_message.Message):
    __slots__ = ("action", "payload")
    ACTION_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_FIELD_NUMBER: _ClassVar[int]
    action: str
    payload: str
    def __init__(self, action: _Optional[str] = ..., payload: _Optional[str] = ...) -> None: ...

class Fetch(_message.Message):
    __slots__ = ("fn", "source", "key", "effects")
    FN_FIELD_NUMBER: _ClassVar[int]
    SOURCE_FIELD_NUMBER: _ClassVar[int]
    KEY_FIELD_NUMBER: _ClassVar[int]
    EFFECTS_FIELD_NUMBER: _ClassVar[int]
    fn: str
    source: str
    key: str
    effects: _containers.RepeatedCompositeFieldContainer[Declaration]
    def __init__(self, fn: _Optional[str] = ..., source: _Optional[str] = ..., key: _Optional[str] = ..., effects: _Optional[_Iterable[_Union[Declaration, _Mapping]]] = ...) -> None: ...

class Answer(_message.Message):
    __slots__ = ("handle", "result", "refusal")
    HANDLE_FIELD_NUMBER: _ClassVar[int]
    RESULT_FIELD_NUMBER: _ClassVar[int]
    REFUSAL_FIELD_NUMBER: _ClassVar[int]
    handle: str
    result: str
    refusal: str
    def __init__(self, handle: _Optional[str] = ..., result: _Optional[str] = ..., refusal: _Optional[str] = ...) -> None: ...

class Act(_message.Message):
    __slots__ = ("owner", "action", "key", "sequence", "target", "previous", "receipt")
    OWNER_FIELD_NUMBER: _ClassVar[int]
    ACTION_FIELD_NUMBER: _ClassVar[int]
    KEY_FIELD_NUMBER: _ClassVar[int]
    SEQUENCE_FIELD_NUMBER: _ClassVar[int]
    TARGET_FIELD_NUMBER: _ClassVar[int]
    PREVIOUS_FIELD_NUMBER: _ClassVar[int]
    RECEIPT_FIELD_NUMBER: _ClassVar[int]
    owner: str
    action: str
    key: str
    sequence: int
    target: str
    previous: str
    receipt: str
    def __init__(self, owner: _Optional[str] = ..., action: _Optional[str] = ..., key: _Optional[str] = ..., sequence: _Optional[int] = ..., target: _Optional[str] = ..., previous: _Optional[str] = ..., receipt: _Optional[str] = ...) -> None: ...

class Outcome(_message.Message):
    __slots__ = ("result", "refusal", "unknown")
    RESULT_FIELD_NUMBER: _ClassVar[int]
    REFUSAL_FIELD_NUMBER: _ClassVar[int]
    UNKNOWN_FIELD_NUMBER: _ClassVar[int]
    result: str
    refusal: str
    unknown: bool
    def __init__(self, result: _Optional[str] = ..., refusal: _Optional[str] = ..., unknown: _Optional[bool] = ...) -> None: ...

class Values(_message.Message):
    __slots__ = ("handle", "payload", "blocked", "answers")
    HANDLE_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_FIELD_NUMBER: _ClassVar[int]
    BLOCKED_FIELD_NUMBER: _ClassVar[int]
    ANSWERS_FIELD_NUMBER: _ClassVar[int]
    handle: str
    payload: str
    blocked: bool
    answers: _containers.RepeatedCompositeFieldContainer[Answer]
    def __init__(self, handle: _Optional[str] = ..., payload: _Optional[str] = ..., blocked: _Optional[bool] = ..., answers: _Optional[_Iterable[_Union[Answer, _Mapping]]] = ...) -> None: ...

class Lookup(_message.Message):
    __slots__ = ("caller", "fn", "args")
    CALLER_FIELD_NUMBER: _ClassVar[int]
    FN_FIELD_NUMBER: _ClassVar[int]
    ARGS_FIELD_NUMBER: _ClassVar[int]
    caller: str
    fn: str
    args: str
    def __init__(self, caller: _Optional[str] = ..., fn: _Optional[str] = ..., args: _Optional[str] = ...) -> None: ...

class Found(_message.Message):
    __slots__ = ("handle", "result")
    HANDLE_FIELD_NUMBER: _ClassVar[int]
    RESULT_FIELD_NUMBER: _ClassVar[int]
    handle: str
    result: str
    def __init__(self, handle: _Optional[str] = ..., result: _Optional[str] = ...) -> None: ...

class Slot(_message.Message):
    __slots__ = ("read", "cached", "local", "declare", "receipt")
    READ_FIELD_NUMBER: _ClassVar[int]
    CACHED_FIELD_NUMBER: _ClassVar[int]
    LOCAL_FIELD_NUMBER: _ClassVar[int]
    DECLARE_FIELD_NUMBER: _ClassVar[int]
    RECEIPT_FIELD_NUMBER: _ClassVar[int]
    read: str
    cached: str
    local: int
    declare: Declaration
    receipt: str
    def __init__(self, read: _Optional[str] = ..., cached: _Optional[str] = ..., local: _Optional[int] = ..., declare: _Optional[_Union[Declaration, _Mapping]] = ..., receipt: _Optional[str] = ...) -> None: ...

class Trace(_message.Message):
    __slots__ = ("fn", "args", "result", "slots", "waits", "deadline_ms")
    FN_FIELD_NUMBER: _ClassVar[int]
    ARGS_FIELD_NUMBER: _ClassVar[int]
    RESULT_FIELD_NUMBER: _ClassVar[int]
    SLOTS_FIELD_NUMBER: _ClassVar[int]
    WAITS_FIELD_NUMBER: _ClassVar[int]
    DEADLINE_MS_FIELD_NUMBER: _ClassVar[int]
    fn: str
    args: str
    result: str
    slots: _containers.RepeatedCompositeFieldContainer[Slot]
    waits: _containers.RepeatedScalarFieldContainer[str]
    deadline_ms: int
    def __init__(self, fn: _Optional[str] = ..., args: _Optional[str] = ..., result: _Optional[str] = ..., slots: _Optional[_Iterable[_Union[Slot, _Mapping]]] = ..., waits: _Optional[_Iterable[str]] = ..., deadline_ms: _Optional[int] = ...) -> None: ...

class RoundResult(_message.Message):
    __slots__ = ("nodes",)
    NODES_FIELD_NUMBER: _ClassVar[int]
    nodes: _containers.RepeatedCompositeFieldContainer[Trace]
    def __init__(self, nodes: _Optional[_Iterable[_Union[Trace, _Mapping]]] = ...) -> None: ...

class Frame(_message.Message):
    __slots__ = ("id", "read_at", "hello", "invoke", "fetch", "values", "lookup", "found", "result", "failure", "act", "outcome")
    ID_FIELD_NUMBER: _ClassVar[int]
    READ_AT_FIELD_NUMBER: _ClassVar[int]
    HELLO_FIELD_NUMBER: _ClassVar[int]
    INVOKE_FIELD_NUMBER: _ClassVar[int]
    FETCH_FIELD_NUMBER: _ClassVar[int]
    VALUES_FIELD_NUMBER: _ClassVar[int]
    LOOKUP_FIELD_NUMBER: _ClassVar[int]
    FOUND_FIELD_NUMBER: _ClassVar[int]
    RESULT_FIELD_NUMBER: _ClassVar[int]
    FAILURE_FIELD_NUMBER: _ClassVar[int]
    ACT_FIELD_NUMBER: _ClassVar[int]
    OUTCOME_FIELD_NUMBER: _ClassVar[int]
    id: str
    read_at: str
    hello: Hello
    invoke: Invoke
    fetch: Fetch
    values: Values
    lookup: Lookup
    found: Found
    result: RoundResult
    failure: str
    act: Act
    outcome: Outcome
    def __init__(self, id: _Optional[str] = ..., read_at: _Optional[str] = ..., hello: _Optional[_Union[Hello, _Mapping]] = ..., invoke: _Optional[_Union[Invoke, _Mapping]] = ..., fetch: _Optional[_Union[Fetch, _Mapping]] = ..., values: _Optional[_Union[Values, _Mapping]] = ..., lookup: _Optional[_Union[Lookup, _Mapping]] = ..., found: _Optional[_Union[Found, _Mapping]] = ..., result: _Optional[_Union[RoundResult, _Mapping]] = ..., failure: _Optional[str] = ..., act: _Optional[_Union[Act, _Mapping]] = ..., outcome: _Optional[_Union[Outcome, _Mapping]] = ...) -> None: ...
