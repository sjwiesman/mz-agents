from mz_workflows_contracts import application_pb2 as _application_pb2
from mz_workflows_contracts import schema_pb2 as _schema_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class Expansion(_message.Message):
    __slots__ = ("application", "models", "loops", "sagas", "agents")
    APPLICATION_FIELD_NUMBER: _ClassVar[int]
    MODELS_FIELD_NUMBER: _ClassVar[int]
    LOOPS_FIELD_NUMBER: _ClassVar[int]
    SAGAS_FIELD_NUMBER: _ClassVar[int]
    AGENTS_FIELD_NUMBER: _ClassVar[int]
    application: _application_pb2.Application
    models: _containers.RepeatedCompositeFieldContainer[Model]
    loops: _containers.RepeatedCompositeFieldContainer[Loop]
    sagas: _containers.RepeatedCompositeFieldContainer[Saga]
    agents: _containers.RepeatedCompositeFieldContainer[Agent]
    def __init__(self, application: _Optional[_Union[_application_pb2.Application, _Mapping]] = ..., models: _Optional[_Iterable[_Union[Model, _Mapping]]] = ..., loops: _Optional[_Iterable[_Union[Loop, _Mapping]]] = ..., sagas: _Optional[_Iterable[_Union[Saga, _Mapping]]] = ..., agents: _Optional[_Iterable[_Union[Agent, _Mapping]]] = ...) -> None: ...

class Grants(_message.Message):
    __slots__ = ("views", "outputs", "calls", "observes", "maintain", "commit")
    VIEWS_FIELD_NUMBER: _ClassVar[int]
    OUTPUTS_FIELD_NUMBER: _ClassVar[int]
    CALLS_FIELD_NUMBER: _ClassVar[int]
    OBSERVES_FIELD_NUMBER: _ClassVar[int]
    MAINTAIN_FIELD_NUMBER: _ClassVar[int]
    COMMIT_FIELD_NUMBER: _ClassVar[int]
    views: _containers.RepeatedScalarFieldContainer[str]
    outputs: _containers.RepeatedScalarFieldContainer[str]
    calls: _containers.RepeatedScalarFieldContainer[str]
    observes: _containers.RepeatedScalarFieldContainer[str]
    maintain: _containers.RepeatedScalarFieldContainer[str]
    commit: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, views: _Optional[_Iterable[str]] = ..., outputs: _Optional[_Iterable[str]] = ..., calls: _Optional[_Iterable[str]] = ..., observes: _Optional[_Iterable[str]] = ..., maintain: _Optional[_Iterable[str]] = ..., commit: _Optional[_Iterable[str]] = ...) -> None: ...

class Model(_message.Message):
    __slots__ = ("name", "version", "timeout_ms", "rules")
    NAME_FIELD_NUMBER: _ClassVar[int]
    VERSION_FIELD_NUMBER: _ClassVar[int]
    TIMEOUT_MS_FIELD_NUMBER: _ClassVar[int]
    RULES_FIELD_NUMBER: _ClassVar[int]
    name: str
    version: str
    timeout_ms: int
    rules: _application_pb2.RuleSettings
    def __init__(self, name: _Optional[str] = ..., version: _Optional[str] = ..., timeout_ms: _Optional[int] = ..., rules: _Optional[_Union[_application_pb2.RuleSettings, _Mapping]] = ...) -> None: ...

class Loop(_message.Message):
    __slots__ = ("name", "state", "inputs", "grants")
    NAME_FIELD_NUMBER: _ClassVar[int]
    STATE_FIELD_NUMBER: _ClassVar[int]
    INPUTS_FIELD_NUMBER: _ClassVar[int]
    GRANTS_FIELD_NUMBER: _ClassVar[int]
    name: str
    state: _schema_pb2.Schema
    inputs: _schema_pb2.Schema
    grants: Grants
    def __init__(self, name: _Optional[str] = ..., state: _Optional[_Union[_schema_pb2.Schema, _Mapping]] = ..., inputs: _Optional[_Union[_schema_pb2.Schema, _Mapping]] = ..., grants: _Optional[_Union[Grants, _Mapping]] = ...) -> None: ...

class Saga(_message.Message):
    __slots__ = ("name", "over", "value", "actions")
    NAME_FIELD_NUMBER: _ClassVar[int]
    OVER_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    ACTIONS_FIELD_NUMBER: _ClassVar[int]
    name: str
    over: str
    value: _schema_pb2.Schema
    actions: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, name: _Optional[str] = ..., over: _Optional[str] = ..., value: _Optional[_Union[_schema_pb2.Schema, _Mapping]] = ..., actions: _Optional[_Iterable[str]] = ...) -> None: ...

class Agent(_message.Message):
    __slots__ = ("name", "over", "case", "model", "instructions", "output", "output_json_schema", "tools", "maintain", "commit", "limits")
    NAME_FIELD_NUMBER: _ClassVar[int]
    OVER_FIELD_NUMBER: _ClassVar[int]
    CASE_FIELD_NUMBER: _ClassVar[int]
    MODEL_FIELD_NUMBER: _ClassVar[int]
    INSTRUCTIONS_FIELD_NUMBER: _ClassVar[int]
    OUTPUT_FIELD_NUMBER: _ClassVar[int]
    OUTPUT_JSON_SCHEMA_FIELD_NUMBER: _ClassVar[int]
    TOOLS_FIELD_NUMBER: _ClassVar[int]
    MAINTAIN_FIELD_NUMBER: _ClassVar[int]
    COMMIT_FIELD_NUMBER: _ClassVar[int]
    LIMITS_FIELD_NUMBER: _ClassVar[int]
    name: str
    over: str
    case: _schema_pb2.Schema
    model: str
    instructions: str
    output: _schema_pb2.Schema
    output_json_schema: str
    tools: _containers.RepeatedCompositeFieldContainer[Tool]
    maintain: _containers.RepeatedScalarFieldContainer[str]
    commit: _containers.RepeatedScalarFieldContainer[str]
    limits: Limits
    def __init__(self, name: _Optional[str] = ..., over: _Optional[str] = ..., case: _Optional[_Union[_schema_pb2.Schema, _Mapping]] = ..., model: _Optional[str] = ..., instructions: _Optional[str] = ..., output: _Optional[_Union[_schema_pb2.Schema, _Mapping]] = ..., output_json_schema: _Optional[str] = ..., tools: _Optional[_Iterable[_Union[Tool, _Mapping]]] = ..., maintain: _Optional[_Iterable[str]] = ..., commit: _Optional[_Iterable[str]] = ..., limits: _Optional[_Union[Limits, _Mapping]] = ...) -> None: ...

class Tool(_message.Message):
    __slots__ = ("name", "description", "parameters_json_schema", "grants", "proposes")
    NAME_FIELD_NUMBER: _ClassVar[int]
    DESCRIPTION_FIELD_NUMBER: _ClassVar[int]
    PARAMETERS_JSON_SCHEMA_FIELD_NUMBER: _ClassVar[int]
    GRANTS_FIELD_NUMBER: _ClassVar[int]
    PROPOSES_FIELD_NUMBER: _ClassVar[int]
    name: str
    description: str
    parameters_json_schema: str
    grants: Grants
    proposes: str
    def __init__(self, name: _Optional[str] = ..., description: _Optional[str] = ..., parameters_json_schema: _Optional[str] = ..., grants: _Optional[_Union[Grants, _Mapping]] = ..., proposes: _Optional[str] = ...) -> None: ...

class Limits(_message.Message):
    __slots__ = ("turns", "calls", "proposals", "request_bytes")
    TURNS_FIELD_NUMBER: _ClassVar[int]
    CALLS_FIELD_NUMBER: _ClassVar[int]
    PROPOSALS_FIELD_NUMBER: _ClassVar[int]
    REQUEST_BYTES_FIELD_NUMBER: _ClassVar[int]
    turns: int
    calls: int
    proposals: int
    request_bytes: int
    def __init__(self, turns: _Optional[int] = ..., calls: _Optional[int] = ..., proposals: _Optional[int] = ..., request_bytes: _Optional[int] = ...) -> None: ...
