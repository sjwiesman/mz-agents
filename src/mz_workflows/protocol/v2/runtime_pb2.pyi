from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class WorkerMessage(_message.Message):
    __slots__ = ("id", "hello", "round", "fetch", "observed", "acted", "draining")
    ID_FIELD_NUMBER: _ClassVar[int]
    HELLO_FIELD_NUMBER: _ClassVar[int]
    ROUND_FIELD_NUMBER: _ClassVar[int]
    FETCH_FIELD_NUMBER: _ClassVar[int]
    OBSERVED_FIELD_NUMBER: _ClassVar[int]
    ACTED_FIELD_NUMBER: _ClassVar[int]
    DRAINING_FIELD_NUMBER: _ClassVar[int]
    id: int
    hello: Hello
    round: RoundResult
    fetch: Fetch
    observed: ObserveResult
    acted: ActResult
    draining: Draining
    def __init__(self, id: _Optional[int] = ..., hello: _Optional[_Union[Hello, _Mapping]] = ..., round: _Optional[_Union[RoundResult, _Mapping]] = ..., fetch: _Optional[_Union[Fetch, _Mapping]] = ..., observed: _Optional[_Union[ObserveResult, _Mapping]] = ..., acted: _Optional[_Union[ActResult, _Mapping]] = ..., draining: _Optional[_Union[Draining, _Mapping]] = ...) -> None: ...

class RuntimeMessage(_message.Message):
    __slots__ = ("id", "welcome", "invoke", "values", "observe", "act", "cancel")
    ID_FIELD_NUMBER: _ClassVar[int]
    WELCOME_FIELD_NUMBER: _ClassVar[int]
    INVOKE_FIELD_NUMBER: _ClassVar[int]
    VALUES_FIELD_NUMBER: _ClassVar[int]
    OBSERVE_FIELD_NUMBER: _ClassVar[int]
    ACT_FIELD_NUMBER: _ClassVar[int]
    CANCEL_FIELD_NUMBER: _ClassVar[int]
    id: int
    welcome: Welcome
    invoke: Invoke
    values: Values
    observe: Observe
    act: Act
    cancel: Cancel
    def __init__(self, id: _Optional[int] = ..., welcome: _Optional[_Union[Welcome, _Mapping]] = ..., invoke: _Optional[_Union[Invoke, _Mapping]] = ..., values: _Optional[_Union[Values, _Mapping]] = ..., observe: _Optional[_Union[Observe, _Mapping]] = ..., act: _Optional[_Union[Act, _Mapping]] = ..., cancel: _Optional[_Union[Cancel, _Mapping]] = ...) -> None: ...

class SdkInfo(_message.Message):
    __slots__ = ("name", "version")
    NAME_FIELD_NUMBER: _ClassVar[int]
    VERSION_FIELD_NUMBER: _ClassVar[int]
    name: str
    version: str
    def __init__(self, name: _Optional[str] = ..., version: _Optional[str] = ...) -> None: ...

class Hello(_message.Message):
    __slots__ = ("worker", "sdk", "manifest", "capacity", "max_message_bytes")
    WORKER_FIELD_NUMBER: _ClassVar[int]
    SDK_FIELD_NUMBER: _ClassVar[int]
    MANIFEST_FIELD_NUMBER: _ClassVar[int]
    CAPACITY_FIELD_NUMBER: _ClassVar[int]
    MAX_MESSAGE_BYTES_FIELD_NUMBER: _ClassVar[int]
    worker: str
    sdk: SdkInfo
    manifest: bytes
    capacity: Capacity
    max_message_bytes: int
    def __init__(self, worker: _Optional[str] = ..., sdk: _Optional[_Union[SdkInfo, _Mapping]] = ..., manifest: _Optional[bytes] = ..., capacity: _Optional[_Union[Capacity, _Mapping]] = ..., max_message_bytes: _Optional[int] = ...) -> None: ...

class Capacity(_message.Message):
    __slots__ = ("invoke", "observe", "act")
    INVOKE_FIELD_NUMBER: _ClassVar[int]
    OBSERVE_FIELD_NUMBER: _ClassVar[int]
    ACT_FIELD_NUMBER: _ClassVar[int]
    invoke: int
    observe: int
    act: int
    def __init__(self, invoke: _Optional[int] = ..., observe: _Optional[int] = ..., act: _Optional[int] = ...) -> None: ...

class Welcome(_message.Message):
    __slots__ = ("code_version", "connection", "effective", "limits", "ping_interval_ms")
    CODE_VERSION_FIELD_NUMBER: _ClassVar[int]
    CONNECTION_FIELD_NUMBER: _ClassVar[int]
    EFFECTIVE_FIELD_NUMBER: _ClassVar[int]
    LIMITS_FIELD_NUMBER: _ClassVar[int]
    PING_INTERVAL_MS_FIELD_NUMBER: _ClassVar[int]
    code_version: str
    connection: str
    effective: Capacity
    limits: Limits
    ping_interval_ms: int
    def __init__(self, code_version: _Optional[str] = ..., connection: _Optional[str] = ..., effective: _Optional[_Union[Capacity, _Mapping]] = ..., limits: _Optional[_Union[Limits, _Mapping]] = ..., ping_interval_ms: _Optional[int] = ...) -> None: ...

class Limits(_message.Message):
    __slots__ = ("max_message_bytes", "max_fetches", "max_keys", "max_hold_ms")
    MAX_MESSAGE_BYTES_FIELD_NUMBER: _ClassVar[int]
    MAX_FETCHES_FIELD_NUMBER: _ClassVar[int]
    MAX_KEYS_FIELD_NUMBER: _ClassVar[int]
    MAX_HOLD_MS_FIELD_NUMBER: _ClassVar[int]
    max_message_bytes: int
    max_fetches: int
    max_keys: int
    max_hold_ms: int
    def __init__(self, max_message_bytes: _Optional[int] = ..., max_fetches: _Optional[int] = ..., max_keys: _Optional[int] = ..., max_hold_ms: _Optional[int] = ...) -> None: ...

class Draining(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class Entry(_message.Message):
    __slots__ = ("key", "value")
    KEY_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    key: str
    value: bytes
    def __init__(self, key: _Optional[str] = ..., value: _Optional[bytes] = ...) -> None: ...

class Held(_message.Message):
    __slots__ = ("key", "scope", "value")
    KEY_FIELD_NUMBER: _ClassVar[int]
    SCOPE_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    key: str
    scope: str
    value: bytes
    def __init__(self, key: _Optional[str] = ..., scope: _Optional[str] = ..., value: _Optional[bytes] = ...) -> None: ...

class Invoke(_message.Message):
    __slots__ = ("invocation_id", "code_version", "workflow", "case_id", "reason", "values", "absent", "read_at", "timers", "deadline_ms", "held", "folds")
    class TimersEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: int
        def __init__(self, key: _Optional[str] = ..., value: _Optional[int] = ...) -> None: ...
    INVOCATION_ID_FIELD_NUMBER: _ClassVar[int]
    CODE_VERSION_FIELD_NUMBER: _ClassVar[int]
    WORKFLOW_FIELD_NUMBER: _ClassVar[int]
    CASE_ID_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    VALUES_FIELD_NUMBER: _ClassVar[int]
    ABSENT_FIELD_NUMBER: _ClassVar[int]
    READ_AT_FIELD_NUMBER: _ClassVar[int]
    TIMERS_FIELD_NUMBER: _ClassVar[int]
    DEADLINE_MS_FIELD_NUMBER: _ClassVar[int]
    HELD_FIELD_NUMBER: _ClassVar[int]
    FOLDS_FIELD_NUMBER: _ClassVar[int]
    invocation_id: str
    code_version: str
    workflow: str
    case_id: str
    reason: str
    values: _containers.RepeatedCompositeFieldContainer[Entry]
    absent: _containers.RepeatedScalarFieldContainer[str]
    read_at: int
    timers: _containers.ScalarMap[str, int]
    deadline_ms: int
    held: _containers.RepeatedCompositeFieldContainer[Held]
    folds: _containers.RepeatedCompositeFieldContainer[Entry]
    def __init__(self, invocation_id: _Optional[str] = ..., code_version: _Optional[str] = ..., workflow: _Optional[str] = ..., case_id: _Optional[str] = ..., reason: _Optional[str] = ..., values: _Optional[_Iterable[_Union[Entry, _Mapping]]] = ..., absent: _Optional[_Iterable[str]] = ..., read_at: _Optional[int] = ..., timers: _Optional[_Mapping[str, int]] = ..., deadline_ms: _Optional[int] = ..., held: _Optional[_Iterable[_Union[Held, _Mapping]]] = ..., folds: _Optional[_Iterable[_Union[Entry, _Mapping]]] = ...) -> None: ...

class Read(_message.Message):
    __slots__ = ("key", "fire_at", "ref", "scope", "peek")
    KEY_FIELD_NUMBER: _ClassVar[int]
    FIRE_AT_FIELD_NUMBER: _ClassVar[int]
    REF_FIELD_NUMBER: _ClassVar[int]
    SCOPE_FIELD_NUMBER: _ClassVar[int]
    PEEK_FIELD_NUMBER: _ClassVar[int]
    key: str
    fire_at: int
    ref: str
    scope: str
    peek: bool
    def __init__(self, key: _Optional[str] = ..., fire_at: _Optional[int] = ..., ref: _Optional[str] = ..., scope: _Optional[str] = ..., peek: _Optional[bool] = ...) -> None: ...

class Call(_message.Message):
    __slots__ = ("fingerprint", "observable", "version", "args", "expire_after_ms", "scope")
    FINGERPRINT_FIELD_NUMBER: _ClassVar[int]
    OBSERVABLE_FIELD_NUMBER: _ClassVar[int]
    VERSION_FIELD_NUMBER: _ClassVar[int]
    ARGS_FIELD_NUMBER: _ClassVar[int]
    EXPIRE_AFTER_MS_FIELD_NUMBER: _ClassVar[int]
    SCOPE_FIELD_NUMBER: _ClassVar[int]
    fingerprint: str
    observable: str
    version: str
    args: bytes
    expire_after_ms: int
    scope: str
    def __init__(self, fingerprint: _Optional[str] = ..., observable: _Optional[str] = ..., version: _Optional[str] = ..., args: _Optional[bytes] = ..., expire_after_ms: _Optional[int] = ..., scope: _Optional[str] = ...) -> None: ...

class Approval(_message.Message):
    __slots__ = ("fingerprint", "name", "queue", "show", "material", "scope")
    FINGERPRINT_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    QUEUE_FIELD_NUMBER: _ClassVar[int]
    SHOW_FIELD_NUMBER: _ClassVar[int]
    MATERIAL_FIELD_NUMBER: _ClassVar[int]
    SCOPE_FIELD_NUMBER: _ClassVar[int]
    fingerprint: str
    name: str
    queue: str
    show: bytes
    material: bytes
    scope: str
    def __init__(self, fingerprint: _Optional[str] = ..., name: _Optional[str] = ..., queue: _Optional[str] = ..., show: _Optional[bytes] = ..., material: _Optional[bytes] = ..., scope: _Optional[str] = ...) -> None: ...

class Spend(_message.Message):
    __slots__ = ("budget", "part", "value")
    BUDGET_FIELD_NUMBER: _ClassVar[int]
    PART_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    budget: str
    part: str
    value: float
    def __init__(self, budget: _Optional[str] = ..., part: _Optional[str] = ..., value: _Optional[float] = ...) -> None: ...

class Effect(_message.Message):
    __slots__ = ("effect_id", "action", "key", "args", "issue", "spend", "compensates", "reissue_of", "scope", "mode", "obligation", "asked", "commit_after_ms", "commit_at_ms")
    class Mode(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        MAINTAIN: _ClassVar[Effect.Mode]
        COMMIT: _ClassVar[Effect.Mode]
    MAINTAIN: Effect.Mode
    COMMIT: Effect.Mode
    EFFECT_ID_FIELD_NUMBER: _ClassVar[int]
    ACTION_FIELD_NUMBER: _ClassVar[int]
    KEY_FIELD_NUMBER: _ClassVar[int]
    ARGS_FIELD_NUMBER: _ClassVar[int]
    ISSUE_FIELD_NUMBER: _ClassVar[int]
    SPEND_FIELD_NUMBER: _ClassVar[int]
    COMPENSATES_FIELD_NUMBER: _ClassVar[int]
    REISSUE_OF_FIELD_NUMBER: _ClassVar[int]
    SCOPE_FIELD_NUMBER: _ClassVar[int]
    MODE_FIELD_NUMBER: _ClassVar[int]
    OBLIGATION_FIELD_NUMBER: _ClassVar[int]
    ASKED_FIELD_NUMBER: _ClassVar[int]
    COMMIT_AFTER_MS_FIELD_NUMBER: _ClassVar[int]
    COMMIT_AT_MS_FIELD_NUMBER: _ClassVar[int]
    effect_id: str
    action: str
    key: str
    args: bytes
    issue: int
    spend: _containers.RepeatedCompositeFieldContainer[Spend]
    compensates: str
    reissue_of: str
    scope: str
    mode: Effect.Mode
    obligation: str
    asked: bytes
    commit_after_ms: int
    commit_at_ms: int
    def __init__(self, effect_id: _Optional[str] = ..., action: _Optional[str] = ..., key: _Optional[str] = ..., args: _Optional[bytes] = ..., issue: _Optional[int] = ..., spend: _Optional[_Iterable[_Union[Spend, _Mapping]]] = ..., compensates: _Optional[str] = ..., reissue_of: _Optional[str] = ..., scope: _Optional[str] = ..., mode: _Optional[_Union[Effect.Mode, str]] = ..., obligation: _Optional[str] = ..., asked: _Optional[bytes] = ..., commit_after_ms: _Optional[int] = ..., commit_at_ms: _Optional[int] = ...) -> None: ...

class Child(_message.Message):
    __slots__ = ("workflow", "case_id", "input", "retain_ms", "scope")
    WORKFLOW_FIELD_NUMBER: _ClassVar[int]
    CASE_ID_FIELD_NUMBER: _ClassVar[int]
    INPUT_FIELD_NUMBER: _ClassVar[int]
    RETAIN_MS_FIELD_NUMBER: _ClassVar[int]
    SCOPE_FIELD_NUMBER: _ClassVar[int]
    workflow: str
    case_id: str
    input: bytes
    retain_ms: int
    scope: str
    def __init__(self, workflow: _Optional[str] = ..., case_id: _Optional[str] = ..., input: _Optional[bytes] = ..., retain_ms: _Optional[int] = ..., scope: _Optional[str] = ...) -> None: ...

class ScopeDone(_message.Message):
    __slots__ = ("scope", "output", "input")
    SCOPE_FIELD_NUMBER: _ClassVar[int]
    OUTPUT_FIELD_NUMBER: _ClassVar[int]
    INPUT_FIELD_NUMBER: _ClassVar[int]
    scope: str
    output: bytes
    input: bytes
    def __init__(self, scope: _Optional[str] = ..., output: _Optional[bytes] = ..., input: _Optional[bytes] = ...) -> None: ...

class ErrorInfo(_message.Message):
    __slots__ = ("type", "message", "traceback")
    TYPE_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    TRACEBACK_FIELD_NUMBER: _ClassVar[int]
    type: str
    message: str
    traceback: str
    def __init__(self, type: _Optional[str] = ..., message: _Optional[str] = ..., traceback: _Optional[str] = ...) -> None: ...

class LogEntry(_message.Message):
    __slots__ = ("level", "msg", "fields")
    class Level(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        INFO: _ClassVar[LogEntry.Level]
        DEBUG: _ClassVar[LogEntry.Level]
        WARNING: _ClassVar[LogEntry.Level]
        ERROR: _ClassVar[LogEntry.Level]
    INFO: LogEntry.Level
    DEBUG: LogEntry.Level
    WARNING: LogEntry.Level
    ERROR: LogEntry.Level
    LEVEL_FIELD_NUMBER: _ClassVar[int]
    MSG_FIELD_NUMBER: _ClassVar[int]
    FIELDS_FIELD_NUMBER: _ClassVar[int]
    level: LogEntry.Level
    msg: str
    fields: bytes
    def __init__(self, level: _Optional[_Union[LogEntry.Level, str]] = ..., msg: _Optional[str] = ..., fields: _Optional[bytes] = ...) -> None: ...

class RoundResult(_message.Message):
    __slots__ = ("status", "reads", "calls", "approvals", "effects", "children", "output", "finished", "failure", "logs", "suspended_on", "scopes_done", "sleeps_until", "error", "timing", "objects", "folds")
    class Status(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        UNSET: _ClassVar[RoundResult.Status]
        PENDING: _ClassVar[RoundResult.Status]
        DONE: _ClassVar[RoundResult.Status]
        FAILED: _ClassVar[RoundResult.Status]
    UNSET: RoundResult.Status
    PENDING: RoundResult.Status
    DONE: RoundResult.Status
    FAILED: RoundResult.Status
    STATUS_FIELD_NUMBER: _ClassVar[int]
    READS_FIELD_NUMBER: _ClassVar[int]
    CALLS_FIELD_NUMBER: _ClassVar[int]
    APPROVALS_FIELD_NUMBER: _ClassVar[int]
    EFFECTS_FIELD_NUMBER: _ClassVar[int]
    CHILDREN_FIELD_NUMBER: _ClassVar[int]
    OUTPUT_FIELD_NUMBER: _ClassVar[int]
    FINISHED_FIELD_NUMBER: _ClassVar[int]
    FAILURE_FIELD_NUMBER: _ClassVar[int]
    LOGS_FIELD_NUMBER: _ClassVar[int]
    SUSPENDED_ON_FIELD_NUMBER: _ClassVar[int]
    SCOPES_DONE_FIELD_NUMBER: _ClassVar[int]
    SLEEPS_UNTIL_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    TIMING_FIELD_NUMBER: _ClassVar[int]
    OBJECTS_FIELD_NUMBER: _ClassVar[int]
    FOLDS_FIELD_NUMBER: _ClassVar[int]
    status: RoundResult.Status
    reads: _containers.RepeatedCompositeFieldContainer[Read]
    calls: _containers.RepeatedCompositeFieldContainer[Call]
    approvals: _containers.RepeatedCompositeFieldContainer[Approval]
    effects: _containers.RepeatedCompositeFieldContainer[Effect]
    children: _containers.RepeatedCompositeFieldContainer[Child]
    output: bytes
    finished: bool
    failure: ErrorInfo
    logs: _containers.RepeatedCompositeFieldContainer[LogEntry]
    suspended_on: _containers.RepeatedScalarFieldContainer[str]
    scopes_done: _containers.RepeatedCompositeFieldContainer[ScopeDone]
    sleeps_until: int
    error: ItemError
    timing: Timing
    objects: _containers.RepeatedCompositeFieldContainer[Entry]
    folds: _containers.RepeatedCompositeFieldContainer[Entry]
    def __init__(self, status: _Optional[_Union[RoundResult.Status, str]] = ..., reads: _Optional[_Iterable[_Union[Read, _Mapping]]] = ..., calls: _Optional[_Iterable[_Union[Call, _Mapping]]] = ..., approvals: _Optional[_Iterable[_Union[Approval, _Mapping]]] = ..., effects: _Optional[_Iterable[_Union[Effect, _Mapping]]] = ..., children: _Optional[_Iterable[_Union[Child, _Mapping]]] = ..., output: _Optional[bytes] = ..., finished: _Optional[bool] = ..., failure: _Optional[_Union[ErrorInfo, _Mapping]] = ..., logs: _Optional[_Iterable[_Union[LogEntry, _Mapping]]] = ..., suspended_on: _Optional[_Iterable[str]] = ..., scopes_done: _Optional[_Iterable[_Union[ScopeDone, _Mapping]]] = ..., sleeps_until: _Optional[int] = ..., error: _Optional[_Union[ItemError, _Mapping]] = ..., timing: _Optional[_Union[Timing, _Mapping]] = ..., objects: _Optional[_Iterable[_Union[Entry, _Mapping]]] = ..., folds: _Optional[_Iterable[_Union[Entry, _Mapping]]] = ...) -> None: ...

class Observe(_message.Message):
    __slots__ = ("workflow", "observable", "version", "args", "fingerprint", "attempt", "code_version", "deadline_ms")
    WORKFLOW_FIELD_NUMBER: _ClassVar[int]
    OBSERVABLE_FIELD_NUMBER: _ClassVar[int]
    VERSION_FIELD_NUMBER: _ClassVar[int]
    ARGS_FIELD_NUMBER: _ClassVar[int]
    FINGERPRINT_FIELD_NUMBER: _ClassVar[int]
    ATTEMPT_FIELD_NUMBER: _ClassVar[int]
    CODE_VERSION_FIELD_NUMBER: _ClassVar[int]
    DEADLINE_MS_FIELD_NUMBER: _ClassVar[int]
    workflow: str
    observable: str
    version: str
    args: bytes
    fingerprint: str
    attempt: int
    code_version: str
    deadline_ms: int
    def __init__(self, workflow: _Optional[str] = ..., observable: _Optional[str] = ..., version: _Optional[str] = ..., args: _Optional[bytes] = ..., fingerprint: _Optional[str] = ..., attempt: _Optional[int] = ..., code_version: _Optional[str] = ..., deadline_ms: _Optional[int] = ...) -> None: ...

class Replaced(_message.Message):
    __slots__ = ("action", "effect_id", "result")
    ACTION_FIELD_NUMBER: _ClassVar[int]
    EFFECT_ID_FIELD_NUMBER: _ClassVar[int]
    RESULT_FIELD_NUMBER: _ClassVar[int]
    action: str
    effect_id: str
    result: bytes
    def __init__(self, action: _Optional[str] = ..., effect_id: _Optional[str] = ..., result: _Optional[bytes] = ...) -> None: ...

class Act(_message.Message):
    __slots__ = ("workflow", "action", "effect_id", "idempotency_key", "args", "attempt", "replaces", "code_version", "deadline_ms")
    WORKFLOW_FIELD_NUMBER: _ClassVar[int]
    ACTION_FIELD_NUMBER: _ClassVar[int]
    EFFECT_ID_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    ARGS_FIELD_NUMBER: _ClassVar[int]
    ATTEMPT_FIELD_NUMBER: _ClassVar[int]
    REPLACES_FIELD_NUMBER: _ClassVar[int]
    CODE_VERSION_FIELD_NUMBER: _ClassVar[int]
    DEADLINE_MS_FIELD_NUMBER: _ClassVar[int]
    workflow: str
    action: str
    effect_id: str
    idempotency_key: str
    args: bytes
    attempt: int
    replaces: Replaced
    code_version: str
    deadline_ms: int
    def __init__(self, workflow: _Optional[str] = ..., action: _Optional[str] = ..., effect_id: _Optional[str] = ..., idempotency_key: _Optional[str] = ..., args: _Optional[bytes] = ..., attempt: _Optional[int] = ..., replaces: _Optional[_Union[Replaced, _Mapping]] = ..., code_version: _Optional[str] = ..., deadline_ms: _Optional[int] = ...) -> None: ...

class BodyFailure(_message.Message):
    __slots__ = ("error",)
    class Class(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        RETRYABLE: _ClassVar[BodyFailure.Class]
        PERMANENT: _ClassVar[BodyFailure.Class]
        UNKNOWN: _ClassVar[BodyFailure.Class]
    RETRYABLE: BodyFailure.Class
    PERMANENT: BodyFailure.Class
    UNKNOWN: BodyFailure.Class
    CLASS_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    error: ErrorInfo
    def __init__(self, error: _Optional[_Union[ErrorInfo, _Mapping]] = ..., **kwargs) -> None: ...

class Throttled(_message.Message):
    __slots__ = ("retry_after_ms",)
    RETRY_AFTER_MS_FIELD_NUMBER: _ClassVar[int]
    retry_after_ms: int
    def __init__(self, retry_after_ms: _Optional[int] = ...) -> None: ...

class ObserveResult(_message.Message):
    __slots__ = ("result", "failure", "error", "throttled", "timing")
    RESULT_FIELD_NUMBER: _ClassVar[int]
    FAILURE_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    THROTTLED_FIELD_NUMBER: _ClassVar[int]
    TIMING_FIELD_NUMBER: _ClassVar[int]
    result: bytes
    failure: BodyFailure
    error: ItemError
    throttled: Throttled
    timing: Timing
    def __init__(self, result: _Optional[bytes] = ..., failure: _Optional[_Union[BodyFailure, _Mapping]] = ..., error: _Optional[_Union[ItemError, _Mapping]] = ..., throttled: _Optional[_Union[Throttled, _Mapping]] = ..., timing: _Optional[_Union[Timing, _Mapping]] = ...) -> None: ...

class ActResult(_message.Message):
    __slots__ = ("result", "failure", "error", "throttled", "timing", "warning")
    RESULT_FIELD_NUMBER: _ClassVar[int]
    FAILURE_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    THROTTLED_FIELD_NUMBER: _ClassVar[int]
    TIMING_FIELD_NUMBER: _ClassVar[int]
    WARNING_FIELD_NUMBER: _ClassVar[int]
    result: bytes
    failure: BodyFailure
    error: ItemError
    throttled: Throttled
    timing: Timing
    warning: str
    def __init__(self, result: _Optional[bytes] = ..., failure: _Optional[_Union[BodyFailure, _Mapping]] = ..., error: _Optional[_Union[ItemError, _Mapping]] = ..., throttled: _Optional[_Union[Throttled, _Mapping]] = ..., timing: _Optional[_Union[Timing, _Mapping]] = ..., warning: _Optional[str] = ...) -> None: ...

class Fetch(_message.Message):
    __slots__ = ("keys",)
    KEYS_FIELD_NUMBER: _ClassVar[int]
    keys: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, keys: _Optional[_Iterable[str]] = ...) -> None: ...

class Values(_message.Message):
    __slots__ = ("read_at", "present", "absent", "more")
    READ_AT_FIELD_NUMBER: _ClassVar[int]
    PRESENT_FIELD_NUMBER: _ClassVar[int]
    ABSENT_FIELD_NUMBER: _ClassVar[int]
    MORE_FIELD_NUMBER: _ClassVar[int]
    read_at: int
    present: _containers.RepeatedCompositeFieldContainer[Entry]
    absent: _containers.RepeatedScalarFieldContainer[str]
    more: bool
    def __init__(self, read_at: _Optional[int] = ..., present: _Optional[_Iterable[_Union[Entry, _Mapping]]] = ..., absent: _Optional[_Iterable[str]] = ..., more: _Optional[bool] = ...) -> None: ...

class Cancel(_message.Message):
    __slots__ = ("reason",)
    class Reason(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        DEADLINE: _ClassVar[Cancel.Reason]
        RESTART: _ClassVar[Cancel.Reason]
        SUPERSEDED: _ClassVar[Cancel.Reason]
    DEADLINE: Cancel.Reason
    RESTART: Cancel.Reason
    SUPERSEDED: Cancel.Reason
    REASON_FIELD_NUMBER: _ClassVar[int]
    reason: Cancel.Reason
    def __init__(self, reason: _Optional[_Union[Cancel.Reason, str]] = ...) -> None: ...

class ItemError(_message.Message):
    __slots__ = ("type", "message")
    class Type(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        BAD_REQUEST: _ClassVar[ItemError.Type]
        NOT_FOUND: _ClassVar[ItemError.Type]
        CODE_VERSION: _ClassVar[ItemError.Type]
        INTERNAL: _ClassVar[ItemError.Type]
        DEADLINE: _ClassVar[ItemError.Type]
        TOO_LARGE: _ClassVar[ItemError.Type]
    BAD_REQUEST: ItemError.Type
    NOT_FOUND: ItemError.Type
    CODE_VERSION: ItemError.Type
    INTERNAL: ItemError.Type
    DEADLINE: ItemError.Type
    TOO_LARGE: ItemError.Type
    TYPE_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    type: ItemError.Type
    message: str
    def __init__(self, type: _Optional[_Union[ItemError.Type, str]] = ..., message: _Optional[str] = ...) -> None: ...

class Timing(_message.Message):
    __slots__ = ("queued_us", "cpu_us", "wait_us", "run_us")
    QUEUED_US_FIELD_NUMBER: _ClassVar[int]
    CPU_US_FIELD_NUMBER: _ClassVar[int]
    WAIT_US_FIELD_NUMBER: _ClassVar[int]
    RUN_US_FIELD_NUMBER: _ClassVar[int]
    queued_us: int
    cpu_us: int
    wait_us: int
    run_us: int
    def __init__(self, queued_us: _Optional[int] = ..., cpu_us: _Optional[int] = ..., wait_us: _Optional[int] = ..., run_us: _Optional[int] = ...) -> None: ...
