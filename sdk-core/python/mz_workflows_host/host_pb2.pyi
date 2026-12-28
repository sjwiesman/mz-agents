from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class BuildResult(_message.Message):
    __slots__ = ("artifact", "fingerprint", "error")
    ARTIFACT_FIELD_NUMBER: _ClassVar[int]
    FINGERPRINT_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    artifact: bytes
    fingerprint: str
    error: str
    def __init__(self, artifact: _Optional[bytes] = ..., fingerprint: _Optional[str] = ..., error: _Optional[str] = ...) -> None: ...

class RuleRequest(_message.Message):
    __slots__ = ("artifact", "rules")
    ARTIFACT_FIELD_NUMBER: _ClassVar[int]
    RULES_FIELD_NUMBER: _ClassVar[int]
    artifact: bytes
    rules: bytes
    def __init__(self, artifact: _Optional[bytes] = ..., rules: _Optional[bytes] = ...) -> None: ...

class RuleResult(_message.Message):
    __slots__ = ("rules", "error")
    RULES_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    rules: bytes
    error: str
    def __init__(self, rules: _Optional[bytes] = ..., error: _Optional[str] = ...) -> None: ...

class ValueRequest(_message.Message):
    __slots__ = ("json", "canonicalize", "validate", "identify")
    JSON_FIELD_NUMBER: _ClassVar[int]
    CANONICALIZE_FIELD_NUMBER: _ClassVar[int]
    VALIDATE_FIELD_NUMBER: _ClassVar[int]
    IDENTIFY_FIELD_NUMBER: _ClassVar[int]
    json: str
    canonicalize: Canonicalize
    validate: Validate
    identify: Identify
    def __init__(self, json: _Optional[str] = ..., canonicalize: _Optional[_Union[Canonicalize, _Mapping]] = ..., validate: _Optional[_Union[Validate, _Mapping]] = ..., identify: _Optional[_Union[Identify, _Mapping]] = ...) -> None: ...

class Canonicalize(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class Validate(_message.Message):
    __slots__ = ("schema",)
    SCHEMA_FIELD_NUMBER: _ClassVar[int]
    schema: bytes
    def __init__(self, schema: _Optional[bytes] = ...) -> None: ...

class Identify(_message.Message):
    __slots__ = ("schema", "identity")
    SCHEMA_FIELD_NUMBER: _ClassVar[int]
    IDENTITY_FIELD_NUMBER: _ClassVar[int]
    schema: bytes
    identity: bytes
    def __init__(self, schema: _Optional[bytes] = ..., identity: _Optional[bytes] = ...) -> None: ...

class ValueResult(_message.Message):
    __slots__ = ("value", "error")
    VALUE_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    value: str
    error: str
    def __init__(self, value: _Optional[str] = ..., error: _Optional[str] = ...) -> None: ...

class Input(_message.Message):
    __slots__ = ("call_budget", "frame", "read", "call", "complete", "unwound", "abort", "declare", "wait", "policy_result", "provider_result", "pause", "observe", "clock", "sleep", "decide", "inspect", "compensate", "enter_tool", "leave_tool", "fail", "introduce", "leave")
    CALL_BUDGET_FIELD_NUMBER: _ClassVar[int]
    FRAME_FIELD_NUMBER: _ClassVar[int]
    READ_FIELD_NUMBER: _ClassVar[int]
    CALL_FIELD_NUMBER: _ClassVar[int]
    COMPLETE_FIELD_NUMBER: _ClassVar[int]
    UNWOUND_FIELD_NUMBER: _ClassVar[int]
    ABORT_FIELD_NUMBER: _ClassVar[int]
    DECLARE_FIELD_NUMBER: _ClassVar[int]
    WAIT_FIELD_NUMBER: _ClassVar[int]
    POLICY_RESULT_FIELD_NUMBER: _ClassVar[int]
    PROVIDER_RESULT_FIELD_NUMBER: _ClassVar[int]
    PAUSE_FIELD_NUMBER: _ClassVar[int]
    OBSERVE_FIELD_NUMBER: _ClassVar[int]
    CLOCK_FIELD_NUMBER: _ClassVar[int]
    SLEEP_FIELD_NUMBER: _ClassVar[int]
    DECIDE_FIELD_NUMBER: _ClassVar[int]
    INSPECT_FIELD_NUMBER: _ClassVar[int]
    COMPENSATE_FIELD_NUMBER: _ClassVar[int]
    ENTER_TOOL_FIELD_NUMBER: _ClassVar[int]
    LEAVE_TOOL_FIELD_NUMBER: _ClassVar[int]
    FAIL_FIELD_NUMBER: _ClassVar[int]
    INTRODUCE_FIELD_NUMBER: _ClassVar[int]
    LEAVE_FIELD_NUMBER: _ClassVar[int]
    call_budget: int
    frame: bytes
    read: Read
    call: Call
    complete: Complete
    unwound: Unwound
    abort: Abort
    declare: Declare
    wait: Wait
    policy_result: PolicyResult
    provider_result: ProviderResult
    pause: Pause
    observe: ObserveRequest
    clock: Clock
    sleep: Sleep
    decide: Decide
    inspect: Inspect
    compensate: Compensate
    enter_tool: EnterTool
    leave_tool: LeaveTool
    fail: Fail
    introduce: Introduce
    leave: Leave
    def __init__(self, call_budget: _Optional[int] = ..., frame: _Optional[bytes] = ..., read: _Optional[_Union[Read, _Mapping]] = ..., call: _Optional[_Union[Call, _Mapping]] = ..., complete: _Optional[_Union[Complete, _Mapping]] = ..., unwound: _Optional[_Union[Unwound, _Mapping]] = ..., abort: _Optional[_Union[Abort, _Mapping]] = ..., declare: _Optional[_Union[Declare, _Mapping]] = ..., wait: _Optional[_Union[Wait, _Mapping]] = ..., policy_result: _Optional[_Union[PolicyResult, _Mapping]] = ..., provider_result: _Optional[_Union[ProviderResult, _Mapping]] = ..., pause: _Optional[_Union[Pause, _Mapping]] = ..., observe: _Optional[_Union[ObserveRequest, _Mapping]] = ..., clock: _Optional[_Union[Clock, _Mapping]] = ..., sleep: _Optional[_Union[Sleep, _Mapping]] = ..., decide: _Optional[_Union[Decide, _Mapping]] = ..., inspect: _Optional[_Union[Inspect, _Mapping]] = ..., compensate: _Optional[_Union[Compensate, _Mapping]] = ..., enter_tool: _Optional[_Union[EnterTool, _Mapping]] = ..., leave_tool: _Optional[_Union[LeaveTool, _Mapping]] = ..., fail: _Optional[_Union[Fail, _Mapping]] = ..., introduce: _Optional[_Union[Introduce, _Mapping]] = ..., leave: _Optional[_Union[Leave, _Mapping]] = ...) -> None: ...

class Introduce(_message.Message):
    __slots__ = ("language", "code")
    LANGUAGE_FIELD_NUMBER: _ClassVar[int]
    CODE_FIELD_NUMBER: _ClassVar[int]
    language: str
    code: str
    def __init__(self, language: _Optional[str] = ..., code: _Optional[str] = ...) -> None: ...

class Leave(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class Read(_message.Message):
    __slots__ = ("token", "source", "key", "required")
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    SOURCE_FIELD_NUMBER: _ClassVar[int]
    KEY_FIELD_NUMBER: _ClassVar[int]
    REQUIRED_FIELD_NUMBER: _ClassVar[int]
    token: int
    source: str
    key: str
    required: bool
    def __init__(self, token: _Optional[int] = ..., source: _Optional[str] = ..., key: _Optional[str] = ..., required: _Optional[bool] = ...) -> None: ...

class Call(_message.Message):
    __slots__ = ("token", "fn", "args", "freeze")
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    FN_FIELD_NUMBER: _ClassVar[int]
    ARGS_FIELD_NUMBER: _ClassVar[int]
    FREEZE_FIELD_NUMBER: _ClassVar[int]
    token: int
    fn: str
    args: str
    freeze: bool
    def __init__(self, token: _Optional[int] = ..., fn: _Optional[str] = ..., args: _Optional[str] = ..., freeze: _Optional[bool] = ...) -> None: ...

class Complete(_message.Message):
    __slots__ = ("token", "result")
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    RESULT_FIELD_NUMBER: _ClassVar[int]
    token: int
    result: str
    def __init__(self, token: _Optional[int] = ..., result: _Optional[str] = ...) -> None: ...

class Unwound(_message.Message):
    __slots__ = ("token",)
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    token: int
    def __init__(self, token: _Optional[int] = ...) -> None: ...

class Abort(_message.Message):
    __slots__ = ("reason",)
    class Reason(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        REASON_UNSPECIFIED: _ClassVar[Abort.Reason]
        REASON_CANCELLED: _ClassVar[Abort.Reason]
        REASON_HOST_FAILED: _ClassVar[Abort.Reason]
    REASON_UNSPECIFIED: Abort.Reason
    REASON_CANCELLED: Abort.Reason
    REASON_HOST_FAILED: Abort.Reason
    REASON_FIELD_NUMBER: _ClassVar[int]
    reason: Abort.Reason
    def __init__(self, reason: _Optional[_Union[Abort.Reason, str]] = ...) -> None: ...

class Output(_message.Message):
    __slots__ = ("frames", "idle", "await_reply", "run", "resume", "unwind", "rejected", "closed", "policy", "provider")
    FRAMES_FIELD_NUMBER: _ClassVar[int]
    IDLE_FIELD_NUMBER: _ClassVar[int]
    AWAIT_REPLY_FIELD_NUMBER: _ClassVar[int]
    RUN_FIELD_NUMBER: _ClassVar[int]
    RESUME_FIELD_NUMBER: _ClassVar[int]
    UNWIND_FIELD_NUMBER: _ClassVar[int]
    REJECTED_FIELD_NUMBER: _ClassVar[int]
    CLOSED_FIELD_NUMBER: _ClassVar[int]
    POLICY_FIELD_NUMBER: _ClassVar[int]
    PROVIDER_FIELD_NUMBER: _ClassVar[int]
    frames: _containers.RepeatedScalarFieldContainer[bytes]
    idle: Idle
    await_reply: AwaitReply
    run: Run
    resume: Resume
    unwind: Unwind
    rejected: Rejected
    closed: Closed
    policy: RunPolicy
    provider: RunProvider
    def __init__(self, frames: _Optional[_Iterable[bytes]] = ..., idle: _Optional[_Union[Idle, _Mapping]] = ..., await_reply: _Optional[_Union[AwaitReply, _Mapping]] = ..., run: _Optional[_Union[Run, _Mapping]] = ..., resume: _Optional[_Union[Resume, _Mapping]] = ..., unwind: _Optional[_Union[Unwind, _Mapping]] = ..., rejected: _Optional[_Union[Rejected, _Mapping]] = ..., closed: _Optional[_Union[Closed, _Mapping]] = ..., policy: _Optional[_Union[RunPolicy, _Mapping]] = ..., provider: _Optional[_Union[RunProvider, _Mapping]] = ...) -> None: ...

class Idle(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class AwaitReply(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class Run(_message.Message):
    __slots__ = ("token", "fn", "args")
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    FN_FIELD_NUMBER: _ClassVar[int]
    ARGS_FIELD_NUMBER: _ClassVar[int]
    token: int
    fn: str
    args: str
    def __init__(self, token: _Optional[int] = ..., fn: _Optional[str] = ..., args: _Optional[str] = ...) -> None: ...

class Resume(_message.Message):
    __slots__ = ("token", "value", "handle", "results", "refusal", "unknown", "observation_failed", "read_at_ms", "answer", "left")
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    HANDLE_FIELD_NUMBER: _ClassVar[int]
    RESULTS_FIELD_NUMBER: _ClassVar[int]
    REFUSAL_FIELD_NUMBER: _ClassVar[int]
    UNKNOWN_FIELD_NUMBER: _ClassVar[int]
    OBSERVATION_FAILED_FIELD_NUMBER: _ClassVar[int]
    READ_AT_MS_FIELD_NUMBER: _ClassVar[int]
    ANSWER_FIELD_NUMBER: _ClassVar[int]
    LEFT_FIELD_NUMBER: _ClassVar[int]
    token: int
    value: str
    handle: int
    results: _containers.RepeatedScalarFieldContainer[str]
    refusal: str
    unknown: str
    observation_failed: bool
    read_at_ms: int
    answer: Answer
    left: Left
    def __init__(self, token: _Optional[int] = ..., value: _Optional[str] = ..., handle: _Optional[int] = ..., results: _Optional[_Iterable[str]] = ..., refusal: _Optional[str] = ..., unknown: _Optional[str] = ..., observation_failed: _Optional[bool] = ..., read_at_ms: _Optional[int] = ..., answer: _Optional[_Union[Answer, _Mapping]] = ..., left: _Optional[_Union[Left, _Mapping]] = ...) -> None: ...

class Unwind(_message.Message):
    __slots__ = ("token",)
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    token: int
    def __init__(self, token: _Optional[int] = ...) -> None: ...

class Rejected(_message.Message):
    __slots__ = ("token", "code", "message")
    class Code(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        CODE_UNSPECIFIED: _ClassVar[Rejected.Code]
        CODE_INVALID_INPUT: _ClassVar[Rejected.Code]
        CODE_UNEXPECTED_INPUT: _ClassVar[Rejected.Code]
        CODE_INACTIVE_TOKEN: _ClassVar[Rejected.Code]
        CODE_STOPPED: _ClassVar[Rejected.Code]
        CODE_NOT_GRANTED: _ClassVar[Rejected.Code]
        CODE_DECLINED: _ClassVar[Rejected.Code]
    CODE_UNSPECIFIED: Rejected.Code
    CODE_INVALID_INPUT: Rejected.Code
    CODE_UNEXPECTED_INPUT: Rejected.Code
    CODE_INACTIVE_TOKEN: Rejected.Code
    CODE_STOPPED: Rejected.Code
    CODE_NOT_GRANTED: Rejected.Code
    CODE_DECLINED: Rejected.Code
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    CODE_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    token: int
    code: Rejected.Code
    message: str
    def __init__(self, token: _Optional[int] = ..., code: _Optional[_Union[Rejected.Code, str]] = ..., message: _Optional[str] = ...) -> None: ...

class Closed(_message.Message):
    __slots__ = ("code", "message")
    class Code(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        CODE_UNSPECIFIED: _ClassVar[Closed.Code]
        CODE_CANCELLED: _ClassVar[Closed.Code]
        CODE_HOST_FAILED: _ClassVar[Closed.Code]
        CODE_INVALID_ARTIFACT: _ClassVar[Closed.Code]
        CODE_PROTOCOL_ERROR: _ClassVar[Closed.Code]
        CODE_UNSUPPORTED_JOB: _ClassVar[Closed.Code]
        CODE_RECURSIVE_CALL: _ClassVar[Closed.Code]
        CODE_LIMIT_EXCEEDED: _ClassVar[Closed.Code]
        CODE_INTERNAL: _ClassVar[Closed.Code]
    CODE_UNSPECIFIED: Closed.Code
    CODE_CANCELLED: Closed.Code
    CODE_HOST_FAILED: Closed.Code
    CODE_INVALID_ARTIFACT: Closed.Code
    CODE_PROTOCOL_ERROR: Closed.Code
    CODE_UNSUPPORTED_JOB: Closed.Code
    CODE_RECURSIVE_CALL: Closed.Code
    CODE_LIMIT_EXCEEDED: Closed.Code
    CODE_INTERNAL: Closed.Code
    CODE_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    code: Closed.Code
    message: str
    def __init__(self, code: _Optional[_Union[Closed.Code, str]] = ..., message: _Optional[str] = ...) -> None: ...

class Declare(_message.Message):
    __slots__ = ("token", "action", "target", "maintain", "promote_after_ms")
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    ACTION_FIELD_NUMBER: _ClassVar[int]
    TARGET_FIELD_NUMBER: _ClassVar[int]
    MAINTAIN_FIELD_NUMBER: _ClassVar[int]
    PROMOTE_AFTER_MS_FIELD_NUMBER: _ClassVar[int]
    token: int
    action: str
    target: str
    maintain: bool
    promote_after_ms: int
    def __init__(self, token: _Optional[int] = ..., action: _Optional[str] = ..., target: _Optional[str] = ..., maintain: _Optional[bool] = ..., promote_after_ms: _Optional[int] = ...) -> None: ...

class ObserveRequest(_message.Message):
    __slots__ = ("token", "name", "args")
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    ARGS_FIELD_NUMBER: _ClassVar[int]
    token: int
    name: str
    args: str
    def __init__(self, token: _Optional[int] = ..., name: _Optional[str] = ..., args: _Optional[str] = ...) -> None: ...

class Wait(_message.Message):
    __slots__ = ("token", "handles")
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    HANDLES_FIELD_NUMBER: _ClassVar[int]
    token: int
    handles: _containers.RepeatedScalarFieldContainer[int]
    def __init__(self, token: _Optional[int] = ..., handles: _Optional[_Iterable[int]] = ...) -> None: ...

class Pause(_message.Message):
    __slots__ = ("token",)
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    token: int
    def __init__(self, token: _Optional[int] = ...) -> None: ...

class Fail(_message.Message):
    __slots__ = ("token", "reason")
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    token: int
    reason: str
    def __init__(self, token: _Optional[int] = ..., reason: _Optional[str] = ...) -> None: ...

class RunPolicy(_message.Message):
    __slots__ = ("token", "name", "payload", "observation", "decision")
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_FIELD_NUMBER: _ClassVar[int]
    OBSERVATION_FIELD_NUMBER: _ClassVar[int]
    DECISION_FIELD_NUMBER: _ClassVar[int]
    token: int
    name: str
    payload: str
    observation: bool
    decision: bool
    def __init__(self, token: _Optional[int] = ..., name: _Optional[str] = ..., payload: _Optional[str] = ..., observation: _Optional[bool] = ..., decision: _Optional[bool] = ...) -> None: ...

class PolicyResult(_message.Message):
    __slots__ = ("token", "rules")
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    RULES_FIELD_NUMBER: _ClassVar[int]
    token: int
    rules: bytes
    def __init__(self, token: _Optional[int] = ..., rules: _Optional[bytes] = ...) -> None: ...

class RunProvider(_message.Message):
    __slots__ = ("token", "kind", "name", "timeout_ms", "args", "receipt", "target", "operation", "owner", "key")
    class Kind(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        KIND_UNSPECIFIED: _ClassVar[RunProvider.Kind]
        APPLY: _ClassVar[RunProvider.Kind]
        LOOKUP: _ClassVar[RunProvider.Kind]
        UPDATE: _ClassVar[RunProvider.Kind]
        UNDO: _ClassVar[RunProvider.Kind]
        OBSERVE: _ClassVar[RunProvider.Kind]
    KIND_UNSPECIFIED: RunProvider.Kind
    APPLY: RunProvider.Kind
    LOOKUP: RunProvider.Kind
    UPDATE: RunProvider.Kind
    UNDO: RunProvider.Kind
    OBSERVE: RunProvider.Kind
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    KIND_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    TIMEOUT_MS_FIELD_NUMBER: _ClassVar[int]
    ARGS_FIELD_NUMBER: _ClassVar[int]
    RECEIPT_FIELD_NUMBER: _ClassVar[int]
    TARGET_FIELD_NUMBER: _ClassVar[int]
    OPERATION_FIELD_NUMBER: _ClassVar[int]
    OWNER_FIELD_NUMBER: _ClassVar[int]
    KEY_FIELD_NUMBER: _ClassVar[int]
    token: int
    kind: RunProvider.Kind
    name: str
    timeout_ms: int
    args: str
    receipt: str
    target: str
    operation: str
    owner: str
    key: str
    def __init__(self, token: _Optional[int] = ..., kind: _Optional[_Union[RunProvider.Kind, str]] = ..., name: _Optional[str] = ..., timeout_ms: _Optional[int] = ..., args: _Optional[str] = ..., receipt: _Optional[str] = ..., target: _Optional[str] = ..., operation: _Optional[str] = ..., owner: _Optional[str] = ..., key: _Optional[str] = ...) -> None: ...

class ProviderResult(_message.Message):
    __slots__ = ("token", "usage", "returned", "refusal", "retryable", "unknown", "invalid", "timed_out", "failed")
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    USAGE_FIELD_NUMBER: _ClassVar[int]
    RETURNED_FIELD_NUMBER: _ClassVar[int]
    REFUSAL_FIELD_NUMBER: _ClassVar[int]
    RETRYABLE_FIELD_NUMBER: _ClassVar[int]
    UNKNOWN_FIELD_NUMBER: _ClassVar[int]
    INVALID_FIELD_NUMBER: _ClassVar[int]
    TIMED_OUT_FIELD_NUMBER: _ClassVar[int]
    FAILED_FIELD_NUMBER: _ClassVar[int]
    token: int
    usage: int
    returned: str
    refusal: str
    retryable: str
    unknown: str
    invalid: bool
    timed_out: bool
    failed: bool
    def __init__(self, token: _Optional[int] = ..., usage: _Optional[int] = ..., returned: _Optional[str] = ..., refusal: _Optional[str] = ..., retryable: _Optional[str] = ..., unknown: _Optional[str] = ..., invalid: _Optional[bool] = ..., timed_out: _Optional[bool] = ..., failed: _Optional[bool] = ...) -> None: ...

class Clock(_message.Message):
    __slots__ = ("token",)
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    token: int
    def __init__(self, token: _Optional[int] = ...) -> None: ...

class Sleep(_message.Message):
    __slots__ = ("token", "deadline_ms")
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    DEADLINE_MS_FIELD_NUMBER: _ClassVar[int]
    token: int
    deadline_ms: int
    def __init__(self, token: _Optional[int] = ..., deadline_ms: _Optional[int] = ...) -> None: ...

class Decide(_message.Message):
    __slots__ = ("token", "result", "otherwise", "deadline_ms", "pending")
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    RESULT_FIELD_NUMBER: _ClassVar[int]
    OTHERWISE_FIELD_NUMBER: _ClassVar[int]
    DEADLINE_MS_FIELD_NUMBER: _ClassVar[int]
    PENDING_FIELD_NUMBER: _ClassVar[int]
    token: int
    result: str
    otherwise: str
    deadline_ms: int
    pending: Review
    def __init__(self, token: _Optional[int] = ..., result: _Optional[str] = ..., otherwise: _Optional[str] = ..., deadline_ms: _Optional[int] = ..., pending: _Optional[_Union[Review, _Mapping]] = ...) -> None: ...

class Review(_message.Message):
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

class Inspect(_message.Message):
    __slots__ = ("token", "handle")
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    HANDLE_FIELD_NUMBER: _ClassVar[int]
    token: int
    handle: int
    def __init__(self, token: _Optional[int] = ..., handle: _Optional[int] = ...) -> None: ...

class Compensate(_message.Message):
    __slots__ = ("token", "handle")
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    HANDLE_FIELD_NUMBER: _ClassVar[int]
    token: int
    handle: int
    def __init__(self, token: _Optional[int] = ..., handle: _Optional[int] = ...) -> None: ...

class Answer(_message.Message):
    __slots__ = ("result", "refusal", "unknown", "acquired")
    RESULT_FIELD_NUMBER: _ClassVar[int]
    REFUSAL_FIELD_NUMBER: _ClassVar[int]
    UNKNOWN_FIELD_NUMBER: _ClassVar[int]
    ACQUIRED_FIELD_NUMBER: _ClassVar[int]
    result: str
    refusal: str
    unknown: str
    acquired: bool
    def __init__(self, result: _Optional[str] = ..., refusal: _Optional[str] = ..., unknown: _Optional[str] = ..., acquired: _Optional[bool] = ...) -> None: ...

class Remembered(_message.Message):
    __slots__ = ("kind", "target", "promote_after_ms", "answer")
    KIND_FIELD_NUMBER: _ClassVar[int]
    TARGET_FIELD_NUMBER: _ClassVar[int]
    PROMOTE_AFTER_MS_FIELD_NUMBER: _ClassVar[int]
    ANSWER_FIELD_NUMBER: _ClassVar[int]
    kind: str
    target: str
    promote_after_ms: int
    answer: Answer
    def __init__(self, kind: _Optional[str] = ..., target: _Optional[str] = ..., promote_after_ms: _Optional[int] = ..., answer: _Optional[_Union[Answer, _Mapping]] = ...) -> None: ...

class EnterTool(_message.Message):
    __slots__ = ("token", "function", "effects")
    class EffectsEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: Remembered
        def __init__(self, key: _Optional[str] = ..., value: _Optional[_Union[Remembered, _Mapping]] = ...) -> None: ...
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    FUNCTION_FIELD_NUMBER: _ClassVar[int]
    EFFECTS_FIELD_NUMBER: _ClassVar[int]
    token: int
    function: bytes
    effects: _containers.MessageMap[str, Remembered]
    def __init__(self, token: _Optional[int] = ..., function: _Optional[bytes] = ..., effects: _Optional[_Mapping[str, Remembered]] = ...) -> None: ...

class LeaveTool(_message.Message):
    __slots__ = ("token",)
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    token: int
    def __init__(self, token: _Optional[int] = ...) -> None: ...

class Left(_message.Message):
    __slots__ = ("effects", "refusal", "unknown")
    class EffectsEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: Remembered
        def __init__(self, key: _Optional[str] = ..., value: _Optional[_Union[Remembered, _Mapping]] = ...) -> None: ...
    EFFECTS_FIELD_NUMBER: _ClassVar[int]
    REFUSAL_FIELD_NUMBER: _ClassVar[int]
    UNKNOWN_FIELD_NUMBER: _ClassVar[int]
    effects: _containers.MessageMap[str, Remembered]
    refusal: str
    unknown: str
    def __init__(self, effects: _Optional[_Mapping[str, Remembered]] = ..., refusal: _Optional[str] = ..., unknown: _Optional[str] = ...) -> None: ...

class LinkInput(_message.Message):
    __slots__ = ("open", "send", "end", "received", "next")
    OPEN_FIELD_NUMBER: _ClassVar[int]
    SEND_FIELD_NUMBER: _ClassVar[int]
    END_FIELD_NUMBER: _ClassVar[int]
    RECEIVED_FIELD_NUMBER: _ClassVar[int]
    NEXT_FIELD_NUMBER: _ClassVar[int]
    open: bytes
    send: Carried
    end: int
    received: bytes
    next: Next
    def __init__(self, open: _Optional[bytes] = ..., send: _Optional[_Union[Carried, _Mapping]] = ..., end: _Optional[int] = ..., received: _Optional[bytes] = ..., next: _Optional[_Union[Next, _Mapping]] = ...) -> None: ...

class Next(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class Carried(_message.Message):
    __slots__ = ("worker", "frame")
    WORKER_FIELD_NUMBER: _ClassVar[int]
    FRAME_FIELD_NUMBER: _ClassVar[int]
    worker: int
    frame: bytes
    def __init__(self, worker: _Optional[int] = ..., frame: _Optional[bytes] = ...) -> None: ...

class LinkOutput(_message.Message):
    __slots__ = ("quiet", "opened", "message", "frame", "over", "failed", "broken")
    QUIET_FIELD_NUMBER: _ClassVar[int]
    OPENED_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    FRAME_FIELD_NUMBER: _ClassVar[int]
    OVER_FIELD_NUMBER: _ClassVar[int]
    FAILED_FIELD_NUMBER: _ClassVar[int]
    BROKEN_FIELD_NUMBER: _ClassVar[int]
    quiet: Quiet
    opened: int
    message: Message
    frame: Carried
    over: Over
    failed: int
    broken: str
    def __init__(self, quiet: _Optional[_Union[Quiet, _Mapping]] = ..., opened: _Optional[int] = ..., message: _Optional[_Union[Message, _Mapping]] = ..., frame: _Optional[_Union[Carried, _Mapping]] = ..., over: _Optional[_Union[Over, _Mapping]] = ..., failed: _Optional[int] = ..., broken: _Optional[str] = ...) -> None: ...

class Quiet(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class Message(_message.Message):
    __slots__ = ("data", "sent")
    DATA_FIELD_NUMBER: _ClassVar[int]
    SENT_FIELD_NUMBER: _ClassVar[int]
    data: bytes
    sent: int
    def __init__(self, data: _Optional[bytes] = ..., sent: _Optional[int] = ...) -> None: ...

class Over(_message.Message):
    __slots__ = ("worker", "cause", "reason")
    class Cause(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        CAUSE_UNSPECIFIED: _ClassVar[Over.Cause]
        CAUSE_LEFT: _ClassVar[Over.Cause]
        CAUSE_REFUSED: _ClassVar[Over.Cause]
        CAUSE_FULL: _ClassVar[Over.Cause]
        CAUSE_FAILED: _ClassVar[Over.Cause]
        CAUSE_EXPIRED: _ClassVar[Over.Cause]
    CAUSE_UNSPECIFIED: Over.Cause
    CAUSE_LEFT: Over.Cause
    CAUSE_REFUSED: Over.Cause
    CAUSE_FULL: Over.Cause
    CAUSE_FAILED: Over.Cause
    CAUSE_EXPIRED: Over.Cause
    WORKER_FIELD_NUMBER: _ClassVar[int]
    CAUSE_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    worker: int
    cause: Over.Cause
    reason: str
    def __init__(self, worker: _Optional[int] = ..., cause: _Optional[_Union[Over.Cause, str]] = ..., reason: _Optional[str] = ...) -> None: ...
