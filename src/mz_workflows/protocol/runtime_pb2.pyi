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
    __slots__ = ("action", "payload", "kind", "promote_after_ms")
    ACTION_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_FIELD_NUMBER: _ClassVar[int]
    KIND_FIELD_NUMBER: _ClassVar[int]
    PROMOTE_AFTER_MS_FIELD_NUMBER: _ClassVar[int]
    action: str
    payload: str
    kind: str
    promote_after_ms: int
    def __init__(self, action: _Optional[str] = ..., payload: _Optional[str] = ..., kind: _Optional[str] = ..., promote_after_ms: _Optional[int] = ...) -> None: ...

class Query(_message.Message):
    __slots__ = ("name", "args")
    NAME_FIELD_NUMBER: _ClassVar[int]
    ARGS_FIELD_NUMBER: _ClassVar[int]
    name: str
    args: str
    def __init__(self, name: _Optional[str] = ..., args: _Optional[str] = ...) -> None: ...

class Observe(_message.Message):
    __slots__ = ("query", "fingerprint", "generation")
    QUERY_FIELD_NUMBER: _ClassVar[int]
    FINGERPRINT_FIELD_NUMBER: _ClassVar[int]
    GENERATION_FIELD_NUMBER: _ClassVar[int]
    query: Query
    fingerprint: str
    generation: int
    def __init__(self, query: _Optional[_Union[Query, _Mapping]] = ..., fingerprint: _Optional[str] = ..., generation: _Optional[int] = ...) -> None: ...

class Fetch(_message.Message):
    __slots__ = ("fn", "source", "key", "effects", "observations")
    FN_FIELD_NUMBER: _ClassVar[int]
    SOURCE_FIELD_NUMBER: _ClassVar[int]
    KEY_FIELD_NUMBER: _ClassVar[int]
    EFFECTS_FIELD_NUMBER: _ClassVar[int]
    OBSERVATIONS_FIELD_NUMBER: _ClassVar[int]
    fn: str
    source: str
    key: str
    effects: _containers.RepeatedCompositeFieldContainer[Declaration]
    observations: _containers.RepeatedCompositeFieldContainer[Query]
    def __init__(self, fn: _Optional[str] = ..., source: _Optional[str] = ..., key: _Optional[str] = ..., effects: _Optional[_Iterable[_Union[Declaration, _Mapping]]] = ..., observations: _Optional[_Iterable[_Union[Query, _Mapping]]] = ...) -> None: ...

class Answer(_message.Message):
    __slots__ = ("acquired_operation", "handle", "result", "refusal")
    ACQUIRED_OPERATION_FIELD_NUMBER: _ClassVar[int]
    HANDLE_FIELD_NUMBER: _ClassVar[int]
    RESULT_FIELD_NUMBER: _ClassVar[int]
    REFUSAL_FIELD_NUMBER: _ClassVar[int]
    acquired_operation: str
    handle: str
    result: str
    refusal: str
    def __init__(self, acquired_operation: _Optional[str] = ..., handle: _Optional[str] = ..., result: _Optional[str] = ..., refusal: _Optional[str] = ...) -> None: ...

class Act(_message.Message):
    __slots__ = ("owner", "action", "key", "target", "previous", "receipt", "operation")
    OWNER_FIELD_NUMBER: _ClassVar[int]
    ACTION_FIELD_NUMBER: _ClassVar[int]
    KEY_FIELD_NUMBER: _ClassVar[int]
    TARGET_FIELD_NUMBER: _ClassVar[int]
    PREVIOUS_FIELD_NUMBER: _ClassVar[int]
    RECEIPT_FIELD_NUMBER: _ClassVar[int]
    OPERATION_FIELD_NUMBER: _ClassVar[int]
    owner: str
    action: str
    key: str
    target: str
    previous: str
    receipt: str
    operation: str
    def __init__(self, owner: _Optional[str] = ..., action: _Optional[str] = ..., key: _Optional[str] = ..., target: _Optional[str] = ..., previous: _Optional[str] = ..., receipt: _Optional[str] = ..., operation: _Optional[str] = ...) -> None: ...

class Outcome(_message.Message):
    __slots__ = ("result", "refusal", "unknown", "retryable", "usage")
    RESULT_FIELD_NUMBER: _ClassVar[int]
    REFUSAL_FIELD_NUMBER: _ClassVar[int]
    UNKNOWN_FIELD_NUMBER: _ClassVar[int]
    RETRYABLE_FIELD_NUMBER: _ClassVar[int]
    USAGE_FIELD_NUMBER: _ClassVar[int]
    result: str
    refusal: str
    unknown: bool
    retryable: str
    usage: int
    def __init__(self, result: _Optional[str] = ..., refusal: _Optional[str] = ..., unknown: _Optional[bool] = ..., retryable: _Optional[str] = ..., usage: _Optional[int] = ...) -> None: ...

class Values(_message.Message):
    __slots__ = ("handle", "payload", "blocked", "answers", "observations")
    HANDLE_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_FIELD_NUMBER: _ClassVar[int]
    BLOCKED_FIELD_NUMBER: _ClassVar[int]
    ANSWERS_FIELD_NUMBER: _ClassVar[int]
    OBSERVATIONS_FIELD_NUMBER: _ClassVar[int]
    handle: str
    payload: str
    blocked: bool
    answers: _containers.RepeatedCompositeFieldContainer[Answer]
    observations: _containers.RepeatedCompositeFieldContainer[Answer]
    def __init__(self, handle: _Optional[str] = ..., payload: _Optional[str] = ..., blocked: _Optional[bool] = ..., answers: _Optional[_Iterable[_Union[Answer, _Mapping]]] = ..., observations: _Optional[_Iterable[_Union[Answer, _Mapping]]] = ...) -> None: ...

class Lookup(_message.Message):
    __slots__ = ("caller", "fn", "args", "step")
    CALLER_FIELD_NUMBER: _ClassVar[int]
    FN_FIELD_NUMBER: _ClassVar[int]
    ARGS_FIELD_NUMBER: _ClassVar[int]
    STEP_FIELD_NUMBER: _ClassVar[int]
    caller: str
    fn: str
    args: str
    step: bool
    def __init__(self, caller: _Optional[str] = ..., fn: _Optional[str] = ..., args: _Optional[str] = ..., step: _Optional[bool] = ...) -> None: ...

class Found(_message.Message):
    __slots__ = ("handle", "result", "cold")
    HANDLE_FIELD_NUMBER: _ClassVar[int]
    RESULT_FIELD_NUMBER: _ClassVar[int]
    COLD_FIELD_NUMBER: _ClassVar[int]
    handle: str
    result: str
    cold: bool
    def __init__(self, handle: _Optional[str] = ..., result: _Optional[str] = ..., cold: _Optional[bool] = ...) -> None: ...

class Slot(_message.Message):
    __slots__ = ("read", "cached", "local", "declare", "receipt", "observation", "sealed")
    READ_FIELD_NUMBER: _ClassVar[int]
    CACHED_FIELD_NUMBER: _ClassVar[int]
    LOCAL_FIELD_NUMBER: _ClassVar[int]
    DECLARE_FIELD_NUMBER: _ClassVar[int]
    RECEIPT_FIELD_NUMBER: _ClassVar[int]
    OBSERVATION_FIELD_NUMBER: _ClassVar[int]
    SEALED_FIELD_NUMBER: _ClassVar[int]
    read: str
    cached: str
    local: int
    declare: Declaration
    receipt: str
    observation: str
    sealed: str
    def __init__(self, read: _Optional[str] = ..., cached: _Optional[str] = ..., local: _Optional[int] = ..., declare: _Optional[_Union[Declaration, _Mapping]] = ..., receipt: _Optional[str] = ..., observation: _Optional[str] = ..., sealed: _Optional[str] = ...) -> None: ...

class Review(_message.Message):
    __slots__ = ("source", "on_rejected", "on_superseded", "expires_at_ms", "expires_after_ms", "on_expired")
    SOURCE_FIELD_NUMBER: _ClassVar[int]
    ON_REJECTED_FIELD_NUMBER: _ClassVar[int]
    ON_SUPERSEDED_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_AT_MS_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_AFTER_MS_FIELD_NUMBER: _ClassVar[int]
    ON_EXPIRED_FIELD_NUMBER: _ClassVar[int]
    source: str
    on_rejected: str
    on_superseded: str
    expires_at_ms: int
    expires_after_ms: int
    on_expired: str
    def __init__(self, source: _Optional[str] = ..., on_rejected: _Optional[str] = ..., on_superseded: _Optional[str] = ..., expires_at_ms: _Optional[int] = ..., expires_after_ms: _Optional[int] = ..., on_expired: _Optional[str] = ...) -> None: ...

class Trace(_message.Message):
    __slots__ = ("fn", "args", "result", "slots", "waits", "deadline_ms", "missing", "proposal", "gap", "finalized", "otherwise", "review")
    FN_FIELD_NUMBER: _ClassVar[int]
    ARGS_FIELD_NUMBER: _ClassVar[int]
    RESULT_FIELD_NUMBER: _ClassVar[int]
    SLOTS_FIELD_NUMBER: _ClassVar[int]
    WAITS_FIELD_NUMBER: _ClassVar[int]
    DEADLINE_MS_FIELD_NUMBER: _ClassVar[int]
    MISSING_FIELD_NUMBER: _ClassVar[int]
    PROPOSAL_FIELD_NUMBER: _ClassVar[int]
    GAP_FIELD_NUMBER: _ClassVar[int]
    FINALIZED_FIELD_NUMBER: _ClassVar[int]
    OTHERWISE_FIELD_NUMBER: _ClassVar[int]
    REVIEW_FIELD_NUMBER: _ClassVar[int]
    fn: str
    args: str
    result: str
    slots: _containers.RepeatedCompositeFieldContainer[Slot]
    waits: _containers.RepeatedScalarFieldContainer[str]
    deadline_ms: int
    missing: _containers.RepeatedScalarFieldContainer[str]
    proposal: str
    gap: bool
    finalized: bool
    otherwise: str
    review: Review
    def __init__(self, fn: _Optional[str] = ..., args: _Optional[str] = ..., result: _Optional[str] = ..., slots: _Optional[_Iterable[_Union[Slot, _Mapping]]] = ..., waits: _Optional[_Iterable[str]] = ..., deadline_ms: _Optional[int] = ..., missing: _Optional[_Iterable[str]] = ..., proposal: _Optional[str] = ..., gap: _Optional[bool] = ..., finalized: _Optional[bool] = ..., otherwise: _Optional[str] = ..., review: _Optional[_Union[Review, _Mapping]] = ...) -> None: ...

class RoundResult(_message.Message):
    __slots__ = ("nodes",)
    NODES_FIELD_NUMBER: _ClassVar[int]
    nodes: _containers.RepeatedCompositeFieldContainer[Trace]
    def __init__(self, nodes: _Optional[_Iterable[_Union[Trace, _Mapping]]] = ...) -> None: ...

class Frame(_message.Message):
    __slots__ = ("id", "read_at", "hello", "invoke", "fetch", "values", "lookup", "found", "result", "failure", "act", "outcome", "observe")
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
    OBSERVE_FIELD_NUMBER: _ClassVar[int]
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
    observe: Observe
    def __init__(self, id: _Optional[str] = ..., read_at: _Optional[str] = ..., hello: _Optional[_Union[Hello, _Mapping]] = ..., invoke: _Optional[_Union[Invoke, _Mapping]] = ..., fetch: _Optional[_Union[Fetch, _Mapping]] = ..., values: _Optional[_Union[Values, _Mapping]] = ..., lookup: _Optional[_Union[Lookup, _Mapping]] = ..., found: _Optional[_Union[Found, _Mapping]] = ..., result: _Optional[_Union[RoundResult, _Mapping]] = ..., failure: _Optional[str] = ..., act: _Optional[_Union[Act, _Mapping]] = ..., outcome: _Optional[_Union[Outcome, _Mapping]] = ..., observe: _Optional[_Union[Observe, _Mapping]] = ...) -> None: ...
