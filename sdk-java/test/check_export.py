"""Check exported declarations from stdin against the shared contract, and print their fingerprint.

With the path of an artifact as its argument, also require that the artifact has the expected bytes.
"""

import sys
from pathlib import Path

from google.protobuf import json_format

from mz_workflows_contracts import application_id, encode_application
from mz_workflows_contracts.application_pb2 import Application

expected = encode_application(json_format.Parse(sys.stdin.read(), Application()))
if len(sys.argv) > 1 and Path(sys.argv[1]).read_bytes() != expected:
    sys.exit(f"{sys.argv[1]} differs from the encoding of the shared contract")
print(application_id(expected))
