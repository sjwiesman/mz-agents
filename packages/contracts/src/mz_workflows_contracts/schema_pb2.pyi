from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class Schema(_message.Message):
    __slots__ = ("root", "definitions")
    ROOT_FIELD_NUMBER: _ClassVar[int]
    DEFINITIONS_FIELD_NUMBER: _ClassVar[int]
    root: Type
    definitions: _containers.RepeatedCompositeFieldContainer[Definition]
    def __init__(self, root: _Optional[_Union[Type, _Mapping]] = ..., definitions: _Optional[_Iterable[_Union[Definition, _Mapping]]] = ...) -> None: ...

class Definition(_message.Message):
    __slots__ = ("name", "type")
    NAME_FIELD_NUMBER: _ClassVar[int]
    TYPE_FIELD_NUMBER: _ClassVar[int]
    name: str
    type: Type
    def __init__(self, name: _Optional[str] = ..., type: _Optional[_Union[Type, _Mapping]] = ...) -> None: ...

class Type(_message.Message):
    __slots__ = ("scalar", "integer", "text", "literal", "list", "tuple", "map", "record", "union", "ref")
    class Scalar(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        SCALAR_UNSPECIFIED: _ClassVar[Type.Scalar]
        JSON: _ClassVar[Type.Scalar]
        NULL: _ClassVar[Type.Scalar]
        BOOLEAN: _ClassVar[Type.Scalar]
        NUMBER: _ClassVar[Type.Scalar]
        DECIMAL: _ClassVar[Type.Scalar]
        TIMESTAMP: _ClassVar[Type.Scalar]
    SCALAR_UNSPECIFIED: Type.Scalar
    JSON: Type.Scalar
    NULL: Type.Scalar
    BOOLEAN: Type.Scalar
    NUMBER: Type.Scalar
    DECIMAL: Type.Scalar
    TIMESTAMP: Type.Scalar
    SCALAR_FIELD_NUMBER: _ClassVar[int]
    INTEGER_FIELD_NUMBER: _ClassVar[int]
    TEXT_FIELD_NUMBER: _ClassVar[int]
    LITERAL_FIELD_NUMBER: _ClassVar[int]
    LIST_FIELD_NUMBER: _ClassVar[int]
    TUPLE_FIELD_NUMBER: _ClassVar[int]
    MAP_FIELD_NUMBER: _ClassVar[int]
    RECORD_FIELD_NUMBER: _ClassVar[int]
    UNION_FIELD_NUMBER: _ClassVar[int]
    REF_FIELD_NUMBER: _ClassVar[int]
    scalar: Type.Scalar
    integer: Integer
    text: Text
    literal: Literal
    list: List
    tuple: Tuple
    map: Map
    record: Record
    union: Union
    ref: str
    def __init__(self, scalar: _Optional[_Union[Type.Scalar, str]] = ..., integer: _Optional[_Union[Integer, _Mapping]] = ..., text: _Optional[_Union[Text, _Mapping]] = ..., literal: _Optional[_Union[Literal, _Mapping]] = ..., list: _Optional[_Union[List, _Mapping]] = ..., tuple: _Optional[_Union[Tuple, _Mapping]] = ..., map: _Optional[_Union[Map, _Mapping]] = ..., record: _Optional[_Union[Record, _Mapping]] = ..., union: _Optional[_Union[Union, _Mapping]] = ..., ref: _Optional[str] = ...) -> None: ...

class Integer(_message.Message):
    __slots__ = ("minimum", "maximum")
    MINIMUM_FIELD_NUMBER: _ClassVar[int]
    MAXIMUM_FIELD_NUMBER: _ClassVar[int]
    minimum: int
    maximum: int
    def __init__(self, minimum: _Optional[int] = ..., maximum: _Optional[int] = ...) -> None: ...

class Text(_message.Message):
    __slots__ = ("min_length", "max_length")
    MIN_LENGTH_FIELD_NUMBER: _ClassVar[int]
    MAX_LENGTH_FIELD_NUMBER: _ClassVar[int]
    min_length: int
    max_length: int
    def __init__(self, min_length: _Optional[int] = ..., max_length: _Optional[int] = ...) -> None: ...

class Literal(_message.Message):
    __slots__ = ("values",)
    VALUES_FIELD_NUMBER: _ClassVar[int]
    values: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, values: _Optional[_Iterable[str]] = ...) -> None: ...

class List(_message.Message):
    __slots__ = ("item", "min_length", "max_length")
    ITEM_FIELD_NUMBER: _ClassVar[int]
    MIN_LENGTH_FIELD_NUMBER: _ClassVar[int]
    MAX_LENGTH_FIELD_NUMBER: _ClassVar[int]
    item: Type
    min_length: int
    max_length: int
    def __init__(self, item: _Optional[_Union[Type, _Mapping]] = ..., min_length: _Optional[int] = ..., max_length: _Optional[int] = ...) -> None: ...

class Tuple(_message.Message):
    __slots__ = ("items",)
    ITEMS_FIELD_NUMBER: _ClassVar[int]
    items: _containers.RepeatedCompositeFieldContainer[Type]
    def __init__(self, items: _Optional[_Iterable[_Union[Type, _Mapping]]] = ...) -> None: ...

class Map(_message.Message):
    __slots__ = ("key", "value", "min_length", "max_length")
    KEY_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    MIN_LENGTH_FIELD_NUMBER: _ClassVar[int]
    MAX_LENGTH_FIELD_NUMBER: _ClassVar[int]
    key: Type
    value: Type
    min_length: int
    max_length: int
    def __init__(self, key: _Optional[_Union[Type, _Mapping]] = ..., value: _Optional[_Union[Type, _Mapping]] = ..., min_length: _Optional[int] = ..., max_length: _Optional[int] = ...) -> None: ...

class Record(_message.Message):
    __slots__ = ("fields",)
    FIELDS_FIELD_NUMBER: _ClassVar[int]
    fields: _containers.RepeatedCompositeFieldContainer[Field]
    def __init__(self, fields: _Optional[_Iterable[_Union[Field, _Mapping]]] = ...) -> None: ...

class Field(_message.Message):
    __slots__ = ("name", "type")
    NAME_FIELD_NUMBER: _ClassVar[int]
    TYPE_FIELD_NUMBER: _ClassVar[int]
    name: str
    type: Type
    def __init__(self, name: _Optional[str] = ..., type: _Optional[_Union[Type, _Mapping]] = ...) -> None: ...

class Union(_message.Message):
    __slots__ = ("options",)
    OPTIONS_FIELD_NUMBER: _ClassVar[int]
    options: _containers.RepeatedCompositeFieldContainer[Type]
    def __init__(self, options: _Optional[_Iterable[_Union[Type, _Mapping]]] = ...) -> None: ...

class Identity(_message.Message):
    __slots__ = ("fields",)
    FIELDS_FIELD_NUMBER: _ClassVar[int]
    fields: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, fields: _Optional[_Iterable[str]] = ...) -> None: ...
