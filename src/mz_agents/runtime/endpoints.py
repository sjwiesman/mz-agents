"""HTTP clients for SDK endpoints, and routing work to the endpoint that serves it."""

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
from mz_agents.protocol.canonical import PROTOCOL_VERSION
from mz_agents.protocol.models import ActionDecl, ToolDecl, WorkflowDecl
from mz_agents.runtime.watch import Park


class EndpointError(Park):
    """A 4xx answer: the endpoint refused the request without running anything (bad version, unknown name,
    authentication). It is a configuration error, so nothing is recorded and the work is parked until the
    runtime restarts and reloads the manifests."""

    def __init__(self, status: int, body: Any) -> None:
        super().__init__(f"endpoint answered {status}: {body}")
        self.status = status
        self.body = body


class EndpointClient:
    """One SDK endpoint. Sends the protocol header, and a bearer token when `secret` is set.

    Each request method raises EndpointError on a 4xx, httpx.HTTPStatusError on a 5xx, httpx transport errors
    as they come, and ValueError (bad JSON or a pydantic ValidationError) for a malformed body. `manifest` is None until
    load_manifest."""

    def __init__(self, url: str, *, secret: str | None = None, transport: httpx.AsyncBaseTransport | None = None,
                 timeout: float = 60.0) -> None:
        headers = {PROTOCOL_HEADER: str(PROTOCOL_VERSION)}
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
        r.raise_for_status()  # 5xx: the caller decides whether to retry.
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
    """Every endpoint's manifest, and which endpoint serves what. Call `load` before any lookup.

    Lookups raise LookupError when no loaded endpoint serves the name. When several endpoints serve the same
    action or tool, the first listed wins."""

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
        """The endpoint for a case: the one serving its assigned code version, or the only endpoint serving
        the workflow when no rollout assigns one. A case of a check, revisit or undo workflow whose assigned
        version does not serve it, or that no rollout assigns while several versions serve it, runs on the
        first endpoint serving it, since it acts on effects any version may have declared. Raises LookupError
        otherwise."""
        candidates = self.serving(workflow)
        if assigned_version is not None:
            for c in candidates:
                if c.manifest.code_version == assigned_version:
                    return c
        if candidates and self._serves_effects(candidates[0].manifest.workflow(workflow)):
            return candidates[0]
        if assigned_version is not None:
            raise LookupError(f"no endpoint serves {workflow} at version {assigned_version}")
        if len(candidates) != 1:
            raise LookupError(f"{len(candidates)} endpoints serve {workflow}; add a rollout row to choose one")
        return candidates[0]

    @staticmethod
    def _serves_effects(wf: WorkflowDecl) -> bool:
        return wf.check is not None or wf.revisit is not None or wf.undo is not None

    def single_versions(self) -> dict[str, str]:
        """Each workflow a user declared (not derived, check, revisit or undo) that exactly one endpoint
        serves, with that endpoint's code version."""
        served: dict[str, list[str]] = {}
        for c in self.clients:
            if c.manifest is None:
                continue
            for w in c.manifest.workflows:
                if w.derived is None and not self._serves_effects(w):
                    served.setdefault(w.name, []).append(c.manifest.code_version)
        return {w: vs[0] for w, vs in served.items() if len(vs) == 1}

    def workflow(self, name: str) -> WorkflowDecl:
        """The declaration from the first manifest that has the workflow. Assumes every code version declares
        the same steps, as EngineSchema.from_manifests requires."""
        for m in self.manifests:
            if (w := m.workflow(name)) is not None:
                return w
        raise LookupError(f"no endpoint serves workflow {name}")

    def action(self, name: str) -> tuple[ActionDecl, EndpointClient]:
        for c in self.clients:
            if c.manifest and (a := c.manifest.action(name)) is not None:
                return a, c
        raise LookupError(f"no endpoint serves action {name}")

    def tool(self, name: str, version: str) -> tuple[ToolDecl, EndpointClient]:
        """The declaration and endpoint of `name` at exactly `version`."""
        for c in self.clients:
            if c.manifest and (t := c.manifest.tool(name)) is not None and t.version == version:
                return t, c
        raise LookupError(f"no endpoint serves tool {name}@{version}")

    async def close(self) -> None:
        for c in self.clients:
            await c.close()
