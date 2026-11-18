"""`python -m mz_agents.protocol` prints the JSON Schema of every protocol message."""

from __future__ import annotations

import json

from pydantic.json_schema import models_json_schema

from mz_agents.protocol.models import (
    ActFailure,
    ActRequest,
    BatchResults,
    HttpError,
    InvokeBatch,
    InvokeRequest,
    InvokeResponse,
    Manifest,
    Ok,
    ToolBatch,
    ToolFailure,
    ToolRequest,
)


def schema() -> dict:
    models = [
        Manifest,
        InvokeBatch,
        InvokeRequest,
        InvokeResponse,
        ToolBatch,
        ToolRequest,
        BatchResults,
        ActRequest,
        Ok,
        ToolFailure,
        ActFailure,
        HttpError,
    ]
    _, top = models_json_schema([(m, "validation") for m in models], title="mz-agents protocol v1", by_alias=True)
    return top


if __name__ == "__main__":
    print(json.dumps(schema(), indent=2, sort_keys=True))
