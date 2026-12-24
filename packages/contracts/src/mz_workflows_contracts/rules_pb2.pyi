from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class Rules(_message.Message):
    __slots__ = ("rules",)
    RULES_FIELD_NUMBER: _ClassVar[int]
    rules: _containers.RepeatedCompositeFieldContainer[Rule]
    def __init__(self, rules: _Optional[_Iterable[_Union[Rule, _Mapping]]] = ...) -> None: ...

class Rule(_message.Message):
    __slots__ = ("check", "take", "add")
    CHECK_FIELD_NUMBER: _ClassVar[int]
    TAKE_FIELD_NUMBER: _ClassVar[int]
    ADD_FIELD_NUMBER: _ClassVar[int]
    check: Check
    take: Take
    add: Add
    def __init__(self, check: _Optional[_Union[Check, _Mapping]] = ..., take: _Optional[_Union[Take, _Mapping]] = ..., add: _Optional[_Union[Add, _Mapping]] = ...) -> None: ...

class Amount(_message.Message):
    __slots__ = ("constant", "terms")
    CONSTANT_FIELD_NUMBER: _ClassVar[int]
    TERMS_FIELD_NUMBER: _ClassVar[int]
    constant: int
    terms: _containers.RepeatedCompositeFieldContainer[Term]
    def __init__(self, constant: _Optional[int] = ..., terms: _Optional[_Iterable[_Union[Term, _Mapping]]] = ...) -> None: ...

class Term(_message.Message):
    __slots__ = ("times", "live", "used", "left", "count")
    TIMES_FIELD_NUMBER: _ClassVar[int]
    LIVE_FIELD_NUMBER: _ClassVar[int]
    USED_FIELD_NUMBER: _ClassVar[int]
    LEFT_FIELD_NUMBER: _ClassVar[int]
    COUNT_FIELD_NUMBER: _ClassVar[int]
    times: int
    live: LiveField
    used: Balance
    left: Balance
    count: Balance
    def __init__(self, times: _Optional[int] = ..., live: _Optional[_Union[LiveField, _Mapping]] = ..., used: _Optional[_Union[Balance, _Mapping]] = ..., left: _Optional[_Union[Balance, _Mapping]] = ..., count: _Optional[_Union[Balance, _Mapping]] = ...) -> None: ...

class LiveField(_message.Message):
    __slots__ = ("view", "key", "field")
    VIEW_FIELD_NUMBER: _ClassVar[int]
    KEY_FIELD_NUMBER: _ClassVar[int]
    FIELD_FIELD_NUMBER: _ClassVar[int]
    view: str
    key: str
    field: str
    def __init__(self, view: _Optional[str] = ..., key: _Optional[str] = ..., field: _Optional[str] = ...) -> None: ...

class Balance(_message.Message):
    __slots__ = ("name", "key")
    NAME_FIELD_NUMBER: _ClassVar[int]
    KEY_FIELD_NUMBER: _ClassVar[int]
    name: str
    key: str
    def __init__(self, name: _Optional[str] = ..., key: _Optional[str] = ...) -> None: ...

class Check(_message.Message):
    __slots__ = ("amount", "on_failure", "otherwise")
    class Failure(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        FAILURE_UNSPECIFIED: _ClassVar[Check.Failure]
        WAIT: _ClassVar[Check.Failure]
        REFUSE: _ClassVar[Check.Failure]
    FAILURE_UNSPECIFIED: Check.Failure
    WAIT: Check.Failure
    REFUSE: Check.Failure
    AMOUNT_FIELD_NUMBER: _ClassVar[int]
    ON_FAILURE_FIELD_NUMBER: _ClassVar[int]
    OTHERWISE_FIELD_NUMBER: _ClassVar[int]
    amount: Amount
    on_failure: Check.Failure
    otherwise: _containers.RepeatedCompositeFieldContainer[Add]
    def __init__(self, amount: _Optional[_Union[Amount, _Mapping]] = ..., on_failure: _Optional[_Union[Check.Failure, str]] = ..., otherwise: _Optional[_Iterable[_Union[Add, _Mapping]]] = ...) -> None: ...

class Take(_message.Message):
    __slots__ = ("pool", "key", "units", "estimate", "otherwise")
    POOL_FIELD_NUMBER: _ClassVar[int]
    KEY_FIELD_NUMBER: _ClassVar[int]
    UNITS_FIELD_NUMBER: _ClassVar[int]
    ESTIMATE_FIELD_NUMBER: _ClassVar[int]
    OTHERWISE_FIELD_NUMBER: _ClassVar[int]
    pool: str
    key: str
    units: Amount
    estimate: bool
    otherwise: _containers.RepeatedCompositeFieldContainer[Add]
    def __init__(self, pool: _Optional[str] = ..., key: _Optional[str] = ..., units: _Optional[_Union[Amount, _Mapping]] = ..., estimate: _Optional[bool] = ..., otherwise: _Optional[_Iterable[_Union[Add, _Mapping]]] = ...) -> None: ...

class Add(_message.Message):
    __slots__ = ("pool", "counter", "key", "units", "when")
    POOL_FIELD_NUMBER: _ClassVar[int]
    COUNTER_FIELD_NUMBER: _ClassVar[int]
    KEY_FIELD_NUMBER: _ClassVar[int]
    UNITS_FIELD_NUMBER: _ClassVar[int]
    WHEN_FIELD_NUMBER: _ClassVar[int]
    pool: str
    counter: str
    key: str
    units: Amount
    when: str
    def __init__(self, pool: _Optional[str] = ..., counter: _Optional[str] = ..., key: _Optional[str] = ..., units: _Optional[_Union[Amount, _Mapping]] = ..., when: _Optional[str] = ...) -> None: ...
