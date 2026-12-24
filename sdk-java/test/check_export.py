"""Check exported declarations from stdin against the shared contract, and print their fingerprint."""

import sys

from google.protobuf import json_format

from mz_workflows_contracts import application_id, encode_application
from mz_workflows_contracts.application_pb2 import Application

print(application_id(encode_application(json_format.Parse(sys.stdin.read(), Application()))))
