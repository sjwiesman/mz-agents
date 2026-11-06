"""Talking to SDK endpoints (protocol §2), and routing work to them."""

from __future__ import annotations

from typing import Any

import httpx

from mz_agents.protocol import (
    ACT_RESPONSE,
    PROTOCOL_HEADER,
    TOOL_RESPONSE,
    ActFailure,
    ActRequest,
    InvokeRequest,
    InvokeResponse,
    Manifest,
    Ok,
    ToolFailure,
    ToolRequest,
)
from mz_agents.protocol import wire
from mz_agents.protocol.models import ActionDecl, ToolDecl, WorkflowDecl


class EndpointError(Exception):
    """A 4xx answer: a configuration problem, not retried until the manifest is reloaded."""

    def __init__(self, status: int, body: Any) -> None:
        super().__init__(f"endpoint answered {status}: {body}")
        self.status = status
        self.body = body


class EndpointClient:
    def __init__(self, url: str, *, secret: str | None = None, transport: httpx.AsyncBaseTransport | None = None,
                 timeout: float = 60.0) -> None:
        headers = {PROTOCOL_HEADER: "0"}
        if secret:
            headers["Authorization"] = f"Bearer {secret}"
        self.url = url
        self._http = httpx.AsyncClient(base_url=url, headers=headers, transport=transport, timeout=timeout)
        self.manifest: Manifest | None = None

    async def _send(self, method: str, path: str, body: Any = None) -> Any:
        content = None if body is None else wire.dumps(body)
        r = await self._http.request(method, path, content=content,
                                     headers=None if body is None else {"content-type": "application/json"})
        if 400 <= r.status_code < 500:
            raise EndpointError(r.status_code, r.text)
        r.raise_for_status()  # 5xx: retried by the caller
        return wire.loads(r.content)

    async def load_manifest(self) -> Manifest:
        self.manifest = Manifest.model_validate(await self._send("GET", "/manifest"))
        return self.manifest

    async def invoke(self, req: InvokeRequest) -> InvokeResponse:
        return InvokeResponse.model_validate(await self._send("POST", "/invoke", req.model_dump()))

    async def tool(self, req: ToolRequest) -> Ok | ToolFailure:
        return TOOL_RESPONSE.validate_python(await self._send("POST", "/tool", req.model_dump()))

    async def act(self, req: ActRequest) -> Ok | ActFailure:
        return ACT_RESPONSE.validate_python(await self._send("POST", "/act", req.model_dump()))

    async def close(self) -> None:
        await self._http.aclose()


class Registry:
    """Every endpoint's manifest, and which endpoint serves what."""

    def __init__(self, clients: list[EndpointClient]) -> None:
        self.clients = clients

    async def load(self) -> None:
        for c in self.clients:
            await c.load_manifest()

    @property
    def manifests(self) -> list[Manifest]:
        return [c.manifest for c in self.clients if c.manifest is not None]

    def serving(self, workflow: str) -> list[EndpointClient]:
        return [c for c in self.clients if c.manifest and c.manifest.workflow(workflow)]

    def endpoint_for(self, workflow: str, assigned_version: str | None) -> EndpointClient:
        """The endpoint for a case: the one serving its assigned code version, or the
        only endpoint serving the workflow when no rollout assigns one."""
        candidates = self.serving(workflow)
        if assigned_version is not None:
            for c in candidates:
                if c.manifest.code_version == assigned_version:
                    return c
            raise LookupError(f"no endpoint serves {workflow} at version {assigned_version}")
        if len(candidates) != 1:
            raise LookupError(f"{len(candidates)} endpoints serve {workflow}; add a rollout row to choose one")
        return candidates[0]

    def workflow(self, name: str) -> WorkflowDecl:
        for m in self.manifests:
            if (w := m.workflow(name)) is not None:
                return w
        raise LookupError(f"no endpoint serves workflow {name}")

    def action(self, name: str) -> tuple[ActionDecl, EndpointClient]:
        for c in self.clients:
            if c.manifest and (a := c.manifest.action(name)) is not None:
                return a, c
        raise LookupError(f"no endpoint serves action {name}")

    def has_check(self, action: str, kind: str) -> bool:
        return any(w.check is not None and w.check.action == action and w.check.kind == kind
                   for m in self.manifests for w in m.workflows)

    def tool(self, name: str, version: str) -> tuple[ToolDecl, EndpointClient]:
        for c in self.clients:
            if c.manifest and (t := c.manifest.tool(name)) is not None and t.version == version:
                return t, c
        raise LookupError(f"no endpoint serves tool {name}@{version}")

    async def close(self) -> None:
        for c in self.clients:
            await c.close()
