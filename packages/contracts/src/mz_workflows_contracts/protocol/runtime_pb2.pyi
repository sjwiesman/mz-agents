from mz_workflows_contracts import rules_pb2 as _rules_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class Hello(_message.Message):
    __slots__ = ("manifest", "version", "language", "code")
    MANIFEST_FIELD_NUMBER: _ClassVar[int]
    VERSION_FIELD_NUMBER: _ClassVar[int]
    LANGUAGE_FIELD_NUMBER: _ClassVar[int]
    CODE_FIELD_NUMBER: _ClassVar[int]
    manifest: str
    version: int
    language: str
    code: str
    def __init__(self, manifest: _Optional[str] = ..., version: _Optional[int] = ..., language: _Optional[str] = ..., code: _Optional[str] = ...) -> None: ...

class Leave(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class AssignmentId(_message.Message):
    __slots__ = ("slot", "epoch")
    SLOT_FIELD_NUMBER: _ClassVar[int]
    EPOCH_FIELD_NUMBER: _ClassVar[int]
    slot: int
    epoch: int
    def __init__(self, slot: _Optional[int] = ..., epoch: _Optional[int] = ...) -> None: ...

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
    __slots__ = ("action", "payload", "kind", "promote_after_ms", "rules")
    ACTION_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_FIELD_NUMBER: _ClassVar[int]
    KIND_FIELD_NUMBER: _ClassVar[int]
    PROMOTE_AFTER_MS_FIELD_NUMBER: _ClassVar[int]
    RULES_FIELD_NUMBER: _ClassVar[int]
    action: str
    payload: str
    kind: str
    promote_after_ms: int
    rules: _rules_pb2.Rules
    def __init__(self, action: _Optional[str] = ..., payload: _Optional[str] = ..., kind: _Optional[str] = ..., promote_after_ms: _Optional[int] = ..., rules: _Optional[_Union[_rules_pb2.Rules, _Mapping]] = ...) -> None: ...

class Query(_message.Message):
    __slots__ = ("name", "args", "rules")
    NAME_FIELD_NUMBER: _ClassVar[int]
    ARGS_FIELD_NUMBER: _ClassVar[int]
    RULES_FIELD_NUMBER: _ClassVar[int]
    name: str
    args: str
    rules: _rules_pb2.Rules
    def __init__(self, name: _Optional[str] = ..., args: _Optional[str] = ..., rules: _Optional[_Union[_rules_pb2.Rules, _Mapping]] = ...) -> None: ...

class Observe(_message.Message):
    __slots__ = ("query",)
    QUERY_FIELD_NUMBER: _ClassVar[int]
    query: Query
    def __init__(self, query: _Optional[_Union[Query, _Mapping]] = ...) -> None: ...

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
    effects: _containers.RepeatedScalarFieldContainer[int]
    observations: _containers.RepeatedCompositeFieldContainer[Query]
    def __init__(self, fn: _Optional[str] = ..., source: _Optional[str] = ..., key: _Optional[str] = ..., effects: _Optional[_Iterable[int]] = ..., observations: _Optional[_Iterable[_Union[Query, _Mapping]]] = ...) -> None: ...

class Answer(_message.Message):
    __slots__ = ("acquired", "result", "refusal", "unknown")
    ACQUIRED_FIELD_NUMBER: _ClassVar[int]
    RESULT_FIELD_NUMBER: _ClassVar[int]
    REFUSAL_FIELD_NUMBER: _ClassVar[int]
    UNKNOWN_FIELD_NUMBER: _ClassVar[int]
    acquired: bool
    result: str
    refusal: str
    unknown: str
    def __init__(self, acquired: _Optional[bool] = ..., result: _Optional[str] = ..., refusal: _Optional[str] = ..., unknown: _Optional[str] = ...) -> None: ...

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
    __slots__ = ("result", "refusal", "retryable", "unknown", "usage")
    RESULT_FIELD_NUMBER: _ClassVar[int]
    REFUSAL_FIELD_NUMBER: _ClassVar[int]
    RETRYABLE_FIELD_NUMBER: _ClassVar[int]
    UNKNOWN_FIELD_NUMBER: _ClassVar[int]
    USAGE_FIELD_NUMBER: _ClassVar[int]
    result: str
    refusal: str
    retryable: str
    unknown: str
    usage: int
    def __init__(self, result: _Optional[str] = ..., refusal: _Optional[str] = ..., retryable: _Optional[str] = ..., unknown: _Optional[str] = ..., usage: _Optional[int] = ...) -> None: ...

class Values(_message.Message):
    __slots__ = ("read_id", "payload", "blocked", "answers", "observations")
    READ_ID_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_FIELD_NUMBER: _ClassVar[int]
    BLOCKED_FIELD_NUMBER: _ClassVar[int]
    ANSWERS_FIELD_NUMBER: _ClassVar[int]
    OBSERVATIONS_FIELD_NUMBER: _ClassVar[int]
    read_id: int
    payload: str
    blocked: bool
    answers: _containers.RepeatedCompositeFieldContainer[Answer]
    observations: _containers.RepeatedCompositeFieldContainer[Answer]
    def __init__(self, read_id: _Optional[int] = ..., payload: _Optional[str] = ..., blocked: _Optional[bool] = ..., answers: _Optional[_Iterable[_Union[Answer, _Mapping]]] = ..., observations: _Optional[_Iterable[_Union[Answer, _Mapping]]] = ...) -> None: ...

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
    __slots__ = ("result", "sealed", "reference")
    RESULT_FIELD_NUMBER: _ClassVar[int]
    SEALED_FIELD_NUMBER: _ClassVar[int]
    REFERENCE_FIELD_NUMBER: _ClassVar[int]
    result: str
    sealed: bool
    reference: Reference
    def __init__(self, result: _Optional[str] = ..., sealed: _Optional[bool] = ..., reference: _Optional[_Union[Reference, _Mapping]] = ...) -> None: ...

class Reference(_message.Message):
    __slots__ = ("position", "occurrence")
    POSITION_FIELD_NUMBER: _ClassVar[int]
    OCCURRENCE_FIELD_NUMBER: _ClassVar[int]
    position: int
    occurrence: str
    def __init__(self, position: _Optional[int] = ..., occurrence: _Optional[str] = ...) -> None: ...

class Until(_message.Message):
    __slots__ = ("source", "accept", "release", "timeout_ms")
    class ReleaseEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    SOURCE_FIELD_NUMBER: _ClassVar[int]
    ACCEPT_FIELD_NUMBER: _ClassVar[int]
    RELEASE_FIELD_NUMBER: _ClassVar[int]
    TIMEOUT_MS_FIELD_NUMBER: _ClassVar[int]
    source: str
    accept: str
    release: _containers.ScalarMap[str, str]
    timeout_ms: int
    def __init__(self, source: _Optional[str] = ..., accept: _Optional[str] = ..., release: _Optional[_Mapping[str, str]] = ..., timeout_ms: _Optional[int] = ...) -> None: ...

class Final(_message.Message):
    __slots__ = ("result", "otherwise", "pending", "deadline_ms", "rules")
    RESULT_FIELD_NUMBER: _ClassVar[int]
    OTHERWISE_FIELD_NUMBER: _ClassVar[int]
    PENDING_FIELD_NUMBER: _ClassVar[int]
    DEADLINE_MS_FIELD_NUMBER: _ClassVar[int]
    RULES_FIELD_NUMBER: _ClassVar[int]
    result: str
    otherwise: str
    pending: Until
    deadline_ms: int
    rules: _rules_pb2.Rules
    def __init__(self, result: _Optional[str] = ..., otherwise: _Optional[str] = ..., pending: _Optional[_Union[Until, _Mapping]] = ..., deadline_ms: _Optional[int] = ..., rules: _Optional[_Union[_rules_pb2.Rules, _Mapping]] = ...) -> None: ...

class End(_message.Message):
    __slots__ = ("result", "suspended", "deadline_ms", "step", "gap", "final", "paused", "failure", "missing")
    RESULT_FIELD_NUMBER: _ClassVar[int]
    SUSPENDED_FIELD_NUMBER: _ClassVar[int]
    DEADLINE_MS_FIELD_NUMBER: _ClassVar[int]
    STEP_FIELD_NUMBER: _ClassVar[int]
    GAP_FIELD_NUMBER: _ClassVar[int]
    FINAL_FIELD_NUMBER: _ClassVar[int]
    PAUSED_FIELD_NUMBER: _ClassVar[int]
    FAILURE_FIELD_NUMBER: _ClassVar[int]
    MISSING_FIELD_NUMBER: _ClassVar[int]
    result: str
    suspended: bool
    deadline_ms: int
    step: bool
    gap: bool
    final: Final
    paused: bool
    failure: str
    missing: bool
    def __init__(self, result: _Optional[str] = ..., suspended: _Optional[bool] = ..., deadline_ms: _Optional[int] = ..., step: _Optional[bool] = ..., gap: _Optional[bool] = ..., final: _Optional[_Union[Final, _Mapping]] = ..., paused: _Optional[bool] = ..., failure: _Optional[str] = ..., missing: _Optional[bool] = ...) -> None: ...

class Fact(_message.Message):
    __slots__ = ("declare", "fetch", "lookup", "repeat", "end", "reread", "compensate")
    DECLARE_FIELD_NUMBER: _ClassVar[int]
    FETCH_FIELD_NUMBER: _ClassVar[int]
    LOOKUP_FIELD_NUMBER: _ClassVar[int]
    REPEAT_FIELD_NUMBER: _ClassVar[int]
    END_FIELD_NUMBER: _ClassVar[int]
    REREAD_FIELD_NUMBER: _ClassVar[int]
    COMPENSATE_FIELD_NUMBER: _ClassVar[int]
    declare: Declaration
    fetch: Fetch
    lookup: Lookup
    repeat: Reference
    end: End
    reread: int
    compensate: int
    def __init__(self, declare: _Optional[_Union[Declaration, _Mapping]] = ..., fetch: _Optional[_Union[Fetch, _Mapping]] = ..., lookup: _Optional[_Union[Lookup, _Mapping]] = ..., repeat: _Optional[_Union[Reference, _Mapping]] = ..., end: _Optional[_Union[End, _Mapping]] = ..., reread: _Optional[int] = ..., compensate: _Optional[int] = ...) -> None: ...

class Batch(_message.Message):
    __slots__ = ("first", "facts")
    FIRST_FIELD_NUMBER: _ClassVar[int]
    FACTS_FIELD_NUMBER: _ClassVar[int]
    first: int
    facts: _containers.RepeatedCompositeFieldContainer[Fact]
    def __init__(self, first: _Optional[int] = ..., facts: _Optional[_Iterable[_Union[Fact, _Mapping]]] = ...) -> None: ...

class Finish(_message.Message):
    __slots__ = ("count",)
    COUNT_FIELD_NUMBER: _ClassVar[int]
    count: int
    def __init__(self, count: _Optional[int] = ...) -> None: ...

class Frame(_message.Message):
    __slots__ = ("id", "assignment", "hello", "invoke", "batch", "values", "finish", "found", "failure", "act", "outcome", "observe", "inquire", "leave")
    ID_FIELD_NUMBER: _ClassVar[int]
    ASSIGNMENT_FIELD_NUMBER: _ClassVar[int]
    HELLO_FIELD_NUMBER: _ClassVar[int]
    INVOKE_FIELD_NUMBER: _ClassVar[int]
    BATCH_FIELD_NUMBER: _ClassVar[int]
    VALUES_FIELD_NUMBER: _ClassVar[int]
    FINISH_FIELD_NUMBER: _ClassVar[int]
    FOUND_FIELD_NUMBER: _ClassVar[int]
    FAILURE_FIELD_NUMBER: _ClassVar[int]
    ACT_FIELD_NUMBER: _ClassVar[int]
    OUTCOME_FIELD_NUMBER: _ClassVar[int]
    OBSERVE_FIELD_NUMBER: _ClassVar[int]
    INQUIRE_FIELD_NUMBER: _ClassVar[int]
    LEAVE_FIELD_NUMBER: _ClassVar[int]
    id: str
    assignment: AssignmentId
    hello: Hello
    invoke: Invoke
    batch: Batch
    values: Values
    finish: Finish
    found: Found
    failure: str
    act: Act
    outcome: Outcome
    observe: Observe
    inquire: Act
    leave: Leave
    def __init__(self, id: _Optional[str] = ..., assignment: _Optional[_Union[AssignmentId, _Mapping]] = ..., hello: _Optional[_Union[Hello, _Mapping]] = ..., invoke: _Optional[_Union[Invoke, _Mapping]] = ..., batch: _Optional[_Union[Batch, _Mapping]] = ..., values: _Optional[_Union[Values, _Mapping]] = ..., finish: _Optional[_Union[Finish, _Mapping]] = ..., found: _Optional[_Union[Found, _Mapping]] = ..., failure: _Optional[str] = ..., act: _Optional[_Union[Act, _Mapping]] = ..., outcome: _Optional[_Union[Outcome, _Mapping]] = ..., observe: _Optional[_Union[Observe, _Mapping]] = ..., inquire: _Optional[_Union[Act, _Mapping]] = ..., leave: _Optional[_Union[Leave, _Mapping]] = ...) -> None: ...
