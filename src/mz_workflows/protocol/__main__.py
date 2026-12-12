"""`python -m mz_workflows.protocol` prints the JSON Schema of the manifest and of the models the messages
carry. The messages themselves are defined in `proto/mz_workflows/runtime/v2/runtime.proto`."""

from __future__ import annotations

import json

from pydantic.json_schema import models_json_schema

from mz_workflows.protocol.models import (
    ActFailure,
    ActRequest,
    InvokeRequest,
    InvokeResponse,
    Manifest,
    ObserveFailure,
    ObserveRequest,
    Ok,
)


def schema() -> dict:
    models = [
        Manifest,
        InvokeRequest,
        InvokeResponse,
        ObserveRequest,
        ActRequest,
        Ok,
        ObserveFailure,
        ActFailure,
    ]
    _, top = models_json_schema(
        [(m, "validation") for m in models], title="mz-workflows protocol v2 models", by_alias=True
    )
    return top


if __name__ == "__main__":
    print(json.dumps(schema(), indent=2, sort_keys=True))
