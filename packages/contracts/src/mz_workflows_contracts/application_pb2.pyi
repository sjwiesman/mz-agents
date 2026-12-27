from mz_workflows_contracts import schema_pb2 as _schema_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class Application(_message.Message):
    __slots__ = ("version", "build", "views", "functions", "actions", "observables", "pools", "counters")
    VERSION_FIELD_NUMBER: _ClassVar[int]
    BUILD_FIELD_NUMBER: _ClassVar[int]
    VIEWS_FIELD_NUMBER: _ClassVar[int]
    FUNCTIONS_FIELD_NUMBER: _ClassVar[int]
    ACTIONS_FIELD_NUMBER: _ClassVar[int]
    OBSERVABLES_FIELD_NUMBER: _ClassVar[int]
    POOLS_FIELD_NUMBER: _ClassVar[int]
    COUNTERS_FIELD_NUMBER: _ClassVar[int]
    version: int
    build: str
    views: _containers.RepeatedCompositeFieldContainer[View]
    functions: _containers.RepeatedCompositeFieldContainer[Function]
    actions: _containers.RepeatedCompositeFieldContainer[Action]
    observables: _containers.RepeatedCompositeFieldContainer[Observable]
    pools: _containers.RepeatedCompositeFieldContainer[Pool]
    counters: _containers.RepeatedCompositeFieldContainer[Counter]
    def __init__(self, version: _Optional[int] = ..., build: _Optional[str] = ..., views: _Optional[_Iterable[_Union[View, _Mapping]]] = ..., functions: _Optional[_Iterable[_Union[Function, _Mapping]]] = ..., actions: _Optional[_Iterable[_Union[Action, _Mapping]]] = ..., observables: _Optional[_Iterable[_Union[Observable, _Mapping]]] = ..., pools: _Optional[_Iterable[_Union[Pool, _Mapping]]] = ..., counters: _Optional[_Iterable[_Union[Counter, _Mapping]]] = ...) -> None: ...

class View(_message.Message):
    __slots__ = ("name", "key_column", "row", "live_fields", "readiness")
    NAME_FIELD_NUMBER: _ClassVar[int]
    KEY_COLUMN_FIELD_NUMBER: _ClassVar[int]
    ROW_FIELD_NUMBER: _ClassVar[int]
    LIVE_FIELDS_FIELD_NUMBER: _ClassVar[int]
    READINESS_FIELD_NUMBER: _ClassVar[int]
    name: str
    key_column: str
    row: _schema_pb2.Schema
    live_fields: _containers.RepeatedScalarFieldContainer[str]
    readiness: str
    def __init__(self, name: _Optional[str] = ..., key_column: _Optional[str] = ..., row: _Optional[_Union[_schema_pb2.Schema, _Mapping]] = ..., live_fields: _Optional[_Iterable[str]] = ..., readiness: _Optional[str] = ...) -> None: ...

class Function(_message.Message):
    __slots__ = ("name", "compute", "workflow", "decision", "result", "views", "outputs", "calls", "observes", "maintain", "commit", "settings")
    NAME_FIELD_NUMBER: _ClassVar[int]
    COMPUTE_FIELD_NUMBER: _ClassVar[int]
    WORKFLOW_FIELD_NUMBER: _ClassVar[int]
    DECISION_FIELD_NUMBER: _ClassVar[int]
    RESULT_FIELD_NUMBER: _ClassVar[int]
    VIEWS_FIELD_NUMBER: _ClassVar[int]
    OUTPUTS_FIELD_NUMBER: _ClassVar[int]
    CALLS_FIELD_NUMBER: _ClassVar[int]
    OBSERVES_FIELD_NUMBER: _ClassVar[int]
    MAINTAIN_FIELD_NUMBER: _ClassVar[int]
    COMMIT_FIELD_NUMBER: _ClassVar[int]
    SETTINGS_FIELD_NUMBER: _ClassVar[int]
    name: str
    compute: Compute
    workflow: Workflow
    decision: Decision
    result: _schema_pb2.Schema
    views: _containers.RepeatedScalarFieldContainer[str]
    outputs: _containers.RepeatedScalarFieldContainer[str]
    calls: _containers.RepeatedScalarFieldContainer[str]
    observes: _containers.RepeatedScalarFieldContainer[str]
    maintain: _containers.RepeatedScalarFieldContainer[str]
    commit: _containers.RepeatedScalarFieldContainer[str]
    settings: str
    def __init__(self, name: _Optional[str] = ..., compute: _Optional[_Union[Compute, _Mapping]] = ..., workflow: _Optional[_Union[Workflow, _Mapping]] = ..., decision: _Optional[_Union[Decision, _Mapping]] = ..., result: _Optional[_Union[_schema_pb2.Schema, _Mapping]] = ..., views: _Optional[_Iterable[str]] = ..., outputs: _Optional[_Iterable[str]] = ..., calls: _Optional[_Iterable[str]] = ..., observes: _Optional[_Iterable[str]] = ..., maintain: _Optional[_Iterable[str]] = ..., commit: _Optional[_Iterable[str]] = ..., settings: _Optional[str] = ...) -> None: ...

class Compute(_message.Message):
    __slots__ = ("args",)
    ARGS_FIELD_NUMBER: _ClassVar[int]
    args: _schema_pb2.Schema
    def __init__(self, args: _Optional[_Union[_schema_pb2.Schema, _Mapping]] = ...) -> None: ...

class Workflow(_message.Message):
    __slots__ = ("over",)
    OVER_FIELD_NUMBER: _ClassVar[int]
    over: str
    def __init__(self, over: _Optional[str] = ...) -> None: ...

class Decision(_message.Message):
    __slots__ = ("over", "page", "rules")
    OVER_FIELD_NUMBER: _ClassVar[int]
    PAGE_FIELD_NUMBER: _ClassVar[int]
    RULES_FIELD_NUMBER: _ClassVar[int]
    over: str
    page: Page
    rules: RuleSettings
    def __init__(self, over: _Optional[str] = ..., page: _Optional[_Union[Page, _Mapping]] = ..., rules: _Optional[_Union[RuleSettings, _Mapping]] = ...) -> None: ...

class Page(_message.Message):
    __slots__ = ("items", "key", "limit")
    ITEMS_FIELD_NUMBER: _ClassVar[int]
    KEY_FIELD_NUMBER: _ClassVar[int]
    LIMIT_FIELD_NUMBER: _ClassVar[int]
    items: str
    key: str
    limit: int
    def __init__(self, items: _Optional[str] = ..., key: _Optional[str] = ..., limit: _Optional[int] = ...) -> None: ...

class Action(_message.Message):
    __slots__ = ("name", "target", "identity", "provider", "allocation", "inverse")
    NAME_FIELD_NUMBER: _ClassVar[int]
    TARGET_FIELD_NUMBER: _ClassVar[int]
    IDENTITY_FIELD_NUMBER: _ClassVar[int]
    PROVIDER_FIELD_NUMBER: _ClassVar[int]
    ALLOCATION_FIELD_NUMBER: _ClassVar[int]
    INVERSE_FIELD_NUMBER: _ClassVar[int]
    name: str
    target: _schema_pb2.Schema
    identity: _schema_pb2.Identity
    provider: Provider
    allocation: Allocation
    inverse: Inverse
    def __init__(self, name: _Optional[str] = ..., target: _Optional[_Union[_schema_pb2.Schema, _Mapping]] = ..., identity: _Optional[_Union[_schema_pb2.Identity, _Mapping]] = ..., provider: _Optional[_Union[Provider, _Mapping]] = ..., allocation: _Optional[_Union[Allocation, _Mapping]] = ..., inverse: _Optional[_Union[Inverse, _Mapping]] = ...) -> None: ...

class Provider(_message.Message):
    __slots__ = ("receipt", "timeout_ms", "update", "undo", "compensate", "lookup_ms", "rules", "idempotent")
    RECEIPT_FIELD_NUMBER: _ClassVar[int]
    TIMEOUT_MS_FIELD_NUMBER: _ClassVar[int]
    UPDATE_FIELD_NUMBER: _ClassVar[int]
    UNDO_FIELD_NUMBER: _ClassVar[int]
    COMPENSATE_FIELD_NUMBER: _ClassVar[int]
    LOOKUP_MS_FIELD_NUMBER: _ClassVar[int]
    RULES_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENT_FIELD_NUMBER: _ClassVar[int]
    receipt: _schema_pb2.Schema
    timeout_ms: int
    update: bool
    undo: bool
    compensate: bool
    lookup_ms: int
    rules: RuleSettings
    idempotent: bool
    def __init__(self, receipt: _Optional[_Union[_schema_pb2.Schema, _Mapping]] = ..., timeout_ms: _Optional[int] = ..., update: _Optional[bool] = ..., undo: _Optional[bool] = ..., compensate: _Optional[bool] = ..., lookup_ms: _Optional[int] = ..., rules: _Optional[_Union[RuleSettings, _Mapping]] = ..., idempotent: _Optional[bool] = ...) -> None: ...

class Allocation(_message.Message):
    __slots__ = ("applied_by", "rules")
    APPLIED_BY_FIELD_NUMBER: _ClassVar[int]
    RULES_FIELD_NUMBER: _ClassVar[int]
    applied_by: str
    rules: RuleSettings
    def __init__(self, applied_by: _Optional[str] = ..., rules: _Optional[_Union[RuleSettings, _Mapping]] = ...) -> None: ...

class Inverse(_message.Message):
    __slots__ = ("action",)
    ACTION_FIELD_NUMBER: _ClassVar[int]
    action: str
    def __init__(self, action: _Optional[str] = ...) -> None: ...

class Observable(_message.Message):
    __slots__ = ("name", "version", "args", "result", "timeout_ms", "ttl_ms", "rules")
    NAME_FIELD_NUMBER: _ClassVar[int]
    VERSION_FIELD_NUMBER: _ClassVar[int]
    ARGS_FIELD_NUMBER: _ClassVar[int]
    RESULT_FIELD_NUMBER: _ClassVar[int]
    TIMEOUT_MS_FIELD_NUMBER: _ClassVar[int]
    TTL_MS_FIELD_NUMBER: _ClassVar[int]
    RULES_FIELD_NUMBER: _ClassVar[int]
    name: str
    version: str
    args: _schema_pb2.Schema
    result: _schema_pb2.Schema
    timeout_ms: int
    ttl_ms: int
    rules: RuleSettings
    def __init__(self, name: _Optional[str] = ..., version: _Optional[str] = ..., args: _Optional[_Union[_schema_pb2.Schema, _Mapping]] = ..., result: _Optional[_Union[_schema_pb2.Schema, _Mapping]] = ..., timeout_ms: _Optional[int] = ..., ttl_ms: _Optional[int] = ..., rules: _Optional[_Union[RuleSettings, _Mapping]] = ...) -> None: ...

class RuleSettings(_message.Message):
    __slots__ = ("wait", "defer_ms", "reserve_after_ms")
    WAIT_FIELD_NUMBER: _ClassVar[int]
    DEFER_MS_FIELD_NUMBER: _ClassVar[int]
    RESERVE_AFTER_MS_FIELD_NUMBER: _ClassVar[int]
    wait: bool
    defer_ms: int
    reserve_after_ms: int
    def __init__(self, wait: _Optional[bool] = ..., defer_ms: _Optional[int] = ..., reserve_after_ms: _Optional[int] = ...) -> None: ...

class Pool(_message.Message):
    __slots__ = ("name", "fixed", "live", "sampled_by", "window_ms", "reusable")
    NAME_FIELD_NUMBER: _ClassVar[int]
    FIXED_FIELD_NUMBER: _ClassVar[int]
    LIVE_FIELD_NUMBER: _ClassVar[int]
    SAMPLED_BY_FIELD_NUMBER: _ClassVar[int]
    WINDOW_MS_FIELD_NUMBER: _ClassVar[int]
    REUSABLE_FIELD_NUMBER: _ClassVar[int]
    name: str
    fixed: int
    live: LiveSupply
    sampled_by: str
    window_ms: int
    reusable: bool
    def __init__(self, name: _Optional[str] = ..., fixed: _Optional[int] = ..., live: _Optional[_Union[LiveSupply, _Mapping]] = ..., sampled_by: _Optional[str] = ..., window_ms: _Optional[int] = ..., reusable: _Optional[bool] = ...) -> None: ...

class LiveSupply(_message.Message):
    __slots__ = ("view", "field", "fixed", "price_field")
    VIEW_FIELD_NUMBER: _ClassVar[int]
    FIELD_FIELD_NUMBER: _ClassVar[int]
    FIXED_FIELD_NUMBER: _ClassVar[int]
    PRICE_FIELD_FIELD_NUMBER: _ClassVar[int]
    view: str
    field: str
    fixed: int
    price_field: str
    def __init__(self, view: _Optional[str] = ..., field: _Optional[str] = ..., fixed: _Optional[int] = ..., price_field: _Optional[str] = ...) -> None: ...

class Counter(_message.Message):
    __slots__ = ("name", "window_ms")
    NAME_FIELD_NUMBER: _ClassVar[int]
    WINDOW_MS_FIELD_NUMBER: _ClassVar[int]
    name: str
    window_ms: int
    def __init__(self, name: _Optional[str] = ..., window_ms: _Optional[int] = ...) -> None: ...
