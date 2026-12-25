"""Check JSON values and derive keys with the Rust core.

    schema = target.SerializeToString(deterministic=True)

    canonicalize('{"b": 1, "a": -0}')                     '{"a":0,"b":1}'
    validate(schema, '{"id":"A","units":3}')              '{"id":"A","units":3}'
    identify(schema, identity, '{"id":"A","units":3}')    'A'

A schema or an identity is a serialized message of the contracts. A caller keeps the bytes, because they
stay the same for every value of a type. The core orders fields as it does when building an artifact.
Each function raises ContractError if the core refuses the value, the schema or the identity.
"""

from mz_workflows_host import host_pb2 as pb

from mz_workflows_contracts import ContractError

from . import _native


def canonicalize(text: str) -> str:
    """The canonical text of a JSON value in any spelling. A repeated key is an error."""
    return _ask(text, pb.ValueRequest(canonicalize=pb.Canonicalize()))


def validate(schema: bytes, text: str) -> str:
    """Check canonical text against a schema, and return it. Another spelling is an error."""
    return _ask(text, pb.ValueRequest(validate=pb.Validate(schema=schema)))


def identify(schema: bytes, identity: bytes, text: str) -> str:
    """Check canonical text against the schema of a target, and return the key of the target."""
    return _ask(text, pb.ValueRequest(identify=pb.Identify(schema=schema, identity=identity)))


def _ask(text: str, request: pb.ValueRequest) -> str:
    try:
        request.json = text
    except UnicodeEncodeError as exc:
        # A Python string can hold a lone surrogate, which UTF-8 cannot.
        raise ContractError("expected valid Unicode text") from exc
    result = pb.ValueResult.FromString(_native.value(request.SerializeToString()))
    if result.WhichOneof("result") != "value":
        raise ContractError(result.error or "the core gave no result")
    return result.value
