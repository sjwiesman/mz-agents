"""Protocol version 2 on the wire: the generated protobuf messages (`runtime_pb2`, from
`proto/mz_workflows/runtime/v2/runtime.proto`) and the codec between them and `protocol.models`."""

from mz_workflows.protocol.v2 import runtime_pb2 as pb

__all__ = ["pb"]
