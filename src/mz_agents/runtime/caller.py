"""Answering open calls: models on the runtime's backends, tools on endpoints.

A call stays in `open_calls` until a result lands, so a crash between making the
call and recording its answer makes the call again. Tools must be safe to repeat.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import timedelta
from typing import Any

import httpx
import jsonschema
import psycopg

from mz_agents.protocol import wire
from mz_agents.protocol import PROTOCOL_VERSION, ModelCallRequest, Ok, ToolCallRequest, ToolRequest
from mz_agents.runtime.db import Pool, logical_now
from mz_agents.runtime.endpoints import Registry
from mz_agents.runtime.models import Model

log = logging.getLogger("mz_agents.runtime")


class Caller:
    """Answers one open call per `handle` and records the result in `results`."""

    def __init__(self, pool: Pool, registry: Registry, models: dict[str, Model], *,
                 error_retry: timedelta = timedelta(minutes=5)) -> None:
        self.pool = pool
        self.registry = registry
        self.models = models
        self.error_retry_ms = round(error_retry / timedelta(milliseconds=1))

    async def handle(self, row: tuple) -> None:
        """Answers an `open_calls` row `(workflow, fingerprint, kind, request, code_version)`.

        A failed model or tool call is recorded as the call's error, which expires after `error_retry`, so
        the call opens again while a run still awaits it. Nothing is recorded, and the call stays
        open, when the call names a model version this runtime does not run (RuntimeError), when the endpoint
        refuses a tool request with a 4xx (EndpointError, which parks the call), and on registry lookup and
        database errors."""
        workflow, fingerprint, kind, request_text, _code_version = row
        request = wire.loads(request_text)
        for field in ("case", "scope", "key", "digest"):
            request.pop(field, None)
        if kind == "model":
            result, error, expires = await self._model(ModelCallRequest.model_validate(request))
        else:
            result, error, expires = await self._tool(workflow, fingerprint, ToolCallRequest.model_validate(request))
        if error is not None:
            expires = self.error_retry_ms
        async with self.pool.connection() as conn:
            await record_result(conn, fingerprint, result, error, expires)

    # Each answers (result, error, ms until the answer expires or None).
    async def _model(self, req: ModelCallRequest) -> tuple[Any, str | None, int | None]:
        model = self.models.get(req.model)
        if model is None:
            return None, f"no model backend registered for alias {req.model!r}", None
        if model.version != req.model_version:
            # Answering would record a result for a version this runtime does not run.
            raise RuntimeError(f"call wants {req.model}@{req.model_version}, runtime has {model.version}")
        try:
            answer = await model.backend.complete(req)
        except Exception as e:  # noqa: BLE001 - recorded as the call's error, which the step sees as ModelError
            log.warning("model %s failed: %s", req.model, e)
            return None, f"{type(e).__name__}: {e}", None
        if req.output_schema is not None:
            # An answer that does not fit the schema is recorded as the call's error, never as its result.
            try:
                jsonschema.validate(answer, req.output_schema)
            except jsonschema.ValidationError as e:
                log.warning("model %s answered outside its schema: %s", req.model, e.message)
                return None, f"ModelOutputInvalid: {e.message}", None
        return answer, None, None

    async def _tool(self, workflow: str, fingerprint: str, req: ToolCallRequest) -> tuple[Any, str | None, int | None]:
        decl, client = self.registry.tool(req.tool, req.version)
        error = "no attempt made"
        for attempt in range(1, decl.retry.max_attempts + 1):
            try:
                res = await client.tool(ToolRequest(protocol=PROTOCOL_VERSION, workflow=workflow, tool=req.tool,
                                                    version=req.version, args=req.args, fingerprint=fingerprint,
                                                    attempt=attempt))
            except httpx.HTTPError as e:
                error = f"{type(e).__name__}: {e}"
            else:
                if isinstance(res, Ok):
                    return res.result, None, req.fresh_for_ms
                error = f"{res.error.type}: {res.error.message}"
                if res.error_class == "permanent":
                    return None, error, None
            if attempt < decl.retry.max_attempts:
                await asyncio.sleep(decl.retry.backoff_ms / 1000 * 2 ** (attempt - 1))
        return None, error, None


async def record_result(conn: psycopg.AsyncConnection, fingerprint: str, result: Any, error: str | None,
                        expires_in: int | None) -> None:
    """Inserts the answer for call `fingerprint`, stamped with the logical time now. With an `error`, `result`
    is ignored and stored as NULL. The answer expires `expires_in` ms after its stamp, and never when None."""
    at = await logical_now(conn)
    await conn.execute(
        "INSERT INTO results (fingerprint, result, error, at, expires_at) "
        "VALUES (%s, %s::jsonb, %s, %s::text::mz_timestamp, %s::text::mz_timestamp)",
        [fingerprint, None if error else wire.dumps(result), error, str(at),
         None if expires_in is None else str(at + expires_in)],
    )
