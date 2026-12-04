"""HTTP clients for SDK endpoints, and routing work to the endpoint that serves it."""

from __future__ import annotations

import asyncio
import logging
from collections import OrderedDict, deque
from collections.abc import Callable, Hashable
from typing import Any

import httpx
from pydantic import BaseModel

from mz_workflows.protocol import (
    ACT_RESPONSE,
    OBSERVE_RESPONSE,
    PROTOCOL_HEADER,
    ActFailure,
    ActRequest,
    BatchItemError,
    BatchResults,
    InvokeRequest,
    InvokeResponse,
    Manifest,
    ObserveFailure,
    ObserveRequest,
    Ok,
    wire,
)
from mz_workflows.protocol.canonical import PROTOCOL_VERSION
from mz_workflows.protocol.models import ActionDecl, ObservableDecl, WorkflowDecl
from mz_workflows.runtime.watch import Park


class EndpointError(Park):
    """A 4xx answer: the endpoint refused the request without running anything (bad version, unknown name,
    authentication). It is a configuration error, so nothing is recorded and the work is parked until the
    runtime restarts and reloads the manifests."""

    def __init__(self, status: int, body: Any) -> None:
        super().__init__(f"endpoint answered {status}: {body}")
        self.status = status
        self.body = body


log = logging.getLogger("mz_workflows.runtime")


class ItemFailed(httpx.HTTPError):
    """The endpoint answered a batch item `internal`: it failed without the body's answer, as a 5xx would."""


# Items whose last batch was lost whole are sent alone next time, so a body that breaks its batch does not
# keep failing the items beside it. At most this many are remembered.
ALONE_MEMORY = 1024


class _Route:
    """Coalesces the requests submitted to one batch route. Whenever fewer than `max_in_flight` batches are
    in flight, it sends what is pending, oldest first and up to `max_batch` items, without waiting for more
    to arrive. A batch never carries two items with one `key`."""

    def __init__(
        self,
        client: EndpointClient,
        path: str,
        *,
        key: Callable[[Any], Hashable],
        parse: Callable[[Any], Any],
        max_batch: int,
        max_in_flight: int,
    ) -> None:
        self.client = client
        self.path = path
        self.key = key
        self.parse = parse
        self.max_batch = max_batch
        self.max_in_flight = max_in_flight
        self.sent = 0  # Batches sent, for tests and metrics.
        self._pending: deque[tuple[BaseModel, asyncio.Future]] = deque()
        self._in_flight = 0
        self._alone: OrderedDict[Hashable, None] = OrderedDict()
        self._tasks: set[asyncio.Task] = set()

    async def submit(self, req: BaseModel) -> Any:
        fut = asyncio.get_running_loop().create_future()
        self._pending.append((req, fut))
        self._pump()
        return await fut

    def _pump(self) -> None:
        while self._in_flight < self.max_in_flight and (batch := self._take()):
            self._in_flight += 1
            task = asyncio.create_task(self._send(batch), name=f"batch:{self.path}")
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

    def _take(self) -> list[tuple[BaseModel, asyncio.Future]]:
        """The next batch, removed from the pending queue. An item to be sent alone goes alone when it is the
        oldest, and waits otherwise."""
        batch: list[tuple[BaseModel, asyncio.Future]] = []
        keys: set[Hashable] = set()
        left: deque[tuple[BaseModel, asyncio.Future]] = deque()
        while self._pending:
            req, fut = self._pending.popleft()
            if fut.done():  # Its submitter was cancelled.
                continue
            k = self.key(req)
            alone = k in self._alone
            if len(batch) >= self.max_batch or k in keys or (alone and batch):
                left.append((req, fut))
                continue
            batch.append((req, fut))
            keys.add(k)
            if alone:
                break
        left.extend(self._pending)
        self._pending = left
        return batch

    async def _send(self, batch: list[tuple[BaseModel, asyncio.Future]]) -> None:
        try:
            self.sent += 1
            results = await self.client._batch(self.path, [req for req, _ in batch])
            if results is None:  # 413: split the batch and send the halves.
                self.max_batch = max(1, len(batch) // 2)
                self._pending.extendleft(reversed(batch))
                return
            for (req, fut), item in zip(batch, results, strict=True):
                if fut.done():
                    continue
                self._alone.pop(self.key(req), None)
                if item.error is not None:
                    fut.set_exception(_item_exception(item.error))
                    continue
                try:
                    fut.set_result(self.parse(item.response))
                except Exception as e:  # noqa: BLE001 - a malformed response fails its own item only
                    fut.set_exception(e)
        except Exception as e:  # noqa: BLE001 - the batch is lost: every item gets its exception
            if len(batch) > 1:
                for req, _ in batch:
                    self._alone[self.key(req)] = None
                    self._alone.move_to_end(self.key(req))
                while len(self._alone) > ALONE_MEMORY:
                    self._alone.popitem(last=False)
            for _, fut in batch:
                if not fut.done():
                    fut.set_exception(e)
        finally:
            self._in_flight -= 1
            self._pump()

    async def close(self) -> None:
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        for _, fut in self._pending:
            fut.cancel()
        self._pending.clear()


def _item_exception(error: BatchItemError) -> Exception:
    """The exception a lone request would have raised for this item's error."""
    if error.type == "bad_request":
        return EndpointError(400, error.message)
    if error.type == "not_found":
        return EndpointError(404, error.message)
    if error.type == "code_version":
        return EndpointError(409, error.message)
    if error.type == "deadline":
        return httpx.ReadTimeout(f"not answered by the batch's deadline: {error.message}")
    return ItemFailed(f"endpoint failed the item: {error.message}")


class EndpointClient:
    """One SDK endpoint. Sends the protocol header, and a bearer token when `secret` is set.

    `invoke` and `observable` requests are coalesced into batches per route: at most `max_in_flight` batches of a
    route are in flight, carrying at most `invoke_batch` and `observe_batch` items. Each batch asks the endpoint
    to answer by `deadline_ratio` of `timeout`. `act` sends one request at a time.

    Each request method raises EndpointError on a 4xx or an item refused as a lone request would be,
    httpx.HTTPStatusError on a 5xx, ItemFailed for an item the endpoint failed, httpx.ReadTimeout for an item
    not answered by its batch's deadline, httpx transport errors as they come, and ValueError (bad JSON or a
    pydantic ValidationError) for a malformed body. A batch that fails whole fails every item in it.
    `manifest` is None until load_manifest."""

    def __init__(
        self,
        url: str,
        *,
        secret: str | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
        timeout: float = 60.0,
        invoke_batch: int = 16,
        observe_batch: int = 64,
        max_in_flight: int = 4,
        deadline_ratio: float = 0.8,
    ) -> None:
        headers = {PROTOCOL_HEADER: str(PROTOCOL_VERSION)}
        if secret:
            headers["Authorization"] = f"Bearer {secret}"
        self.url = url
        self._http = httpx.AsyncClient(base_url=url, headers=headers, transport=transport, timeout=timeout)
        self._deadline_ms = int(timeout * deadline_ratio * 1000)
        self.manifest: Manifest | None = None
        self.invokes = _Route(
            self,
            "/invoke",
            key=lambda r: (r.workflow, r.case_id),
            parse=InvokeResponse.model_validate,
            max_batch=invoke_batch,
            max_in_flight=max_in_flight,
        )
        self.observations = _Route(
            self,
            "/observe",
            key=lambda r: r.fingerprint,
            parse=OBSERVE_RESPONSE.validate_python,
            max_batch=observe_batch,
            max_in_flight=max_in_flight,
        )

    async def _send(self, method: str, path: str, body: Any = None) -> Any:
        content = None if body is None else wire.dumps(body)
        r = await self._http.request(
            method, path, content=content, headers=None if body is None else {"content-type": "application/json"}
        )
        if 400 <= r.status_code < 500:
            raise EndpointError(r.status_code, r.text)
        r.raise_for_status()  # 5xx: the caller decides whether to retry.
        return wire.loads(r.content)

    async def load_manifest(self) -> Manifest:
        self.manifest = Manifest.model_validate(await self._send("GET", "/manifest"))
        return self.manifest

    @property
    def loaded(self) -> Manifest:
        """The manifest `load_manifest` fetched. Raises RuntimeError before it has."""
        if self.manifest is None:
            raise RuntimeError(f"endpoint {self.url}: load_manifest has not run")
        return self.manifest

    async def _batch(self, path: str, reqs: list[BaseModel]) -> list | None:
        """Sends one batch and returns its result items, in order, or None when the endpoint answered 413."""
        body = {
            "protocol": PROTOCOL_VERSION,
            "deadline_ms": self._deadline_ms,
            "requests": [r.model_dump() for r in reqs],
        }
        try:
            answer = BatchResults.model_validate(await self._send("POST", path, body))
        except EndpointError as e:
            if e.status == 413 and len(reqs) > 1:
                return None
            raise
        if len(answer.results) != len(reqs):
            raise ValueError(f"{path} answered {len(answer.results)} results for {len(reqs)} requests")
        return answer.results

    async def invoke(self, req: InvokeRequest) -> InvokeResponse:
        return await self.invokes.submit(req)

    async def observe(self, req: ObserveRequest) -> Ok | ObserveFailure:
        return await self.observations.submit(req)

    async def act(self, req: ActRequest) -> Ok | ActFailure:
        return ACT_RESPONSE.validate_python(await self._send("POST", "/act", req.model_dump()))

    async def close(self) -> None:
        await self.invokes.close()
        await self.observations.close()
        await self._http.aclose()


class Registry:
    """Every endpoint's manifest, and which endpoint serves what. Call `load` before any lookup.

    Lookups raise LookupError when no loaded endpoint serves the name. When several endpoints serve the same
    action or observable, the first listed wins."""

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
        the workflow when no rollout assigns one. A case of a check or undo workflow whose assigned
        version does not serve it, or that no rollout assigns while several versions serve it, runs on the
        first endpoint serving it, since it acts on effects any version may have declared. Raises LookupError
        otherwise."""
        candidates = self.serving(workflow)
        if assigned_version is not None:
            for c in candidates:
                if c.loaded.code_version == assigned_version:
                    return c
        if candidates and self._serves_effects(candidates[0].loaded.workflow(workflow)):
            return candidates[0]
        if assigned_version is not None:
            raise LookupError(f"no endpoint serves {workflow} at version {assigned_version}")
        if len(candidates) != 1:
            raise LookupError(f"{len(candidates)} endpoints serve {workflow}; add a rollout row to choose one")
        return candidates[0]

    @staticmethod
    def _serves_effects(wf: WorkflowDecl | None) -> bool:
        return wf is not None and (wf.check is not None or wf.undo is not None)

    def single_versions(self) -> dict[str, str]:
        """Each workflow a user declared (not a check or undo workflow) that exactly one endpoint
        serves, with that endpoint's code version."""
        served: dict[str, list[str]] = {}
        for c in self.clients:
            if c.manifest is None:
                continue
            for w in c.manifest.workflows:
                if not self._serves_effects(w):
                    served.setdefault(w.name, []).append(c.manifest.code_version)
        return {w: vs[0] for w, vs in served.items() if len(vs) == 1}

    def workflow(self, name: str) -> WorkflowDecl:
        """The declaration from the first manifest that has the workflow. Assumes every code version declares
        the same case source, as EngineSchema.from_manifests requires."""
        for m in self.manifests:
            if (w := m.workflow(name)) is not None:
                return w
        raise LookupError(f"no endpoint serves workflow {name}")

    def action(self, name: str) -> tuple[ActionDecl, EndpointClient]:
        for c in self.clients:
            if c.manifest and (a := c.manifest.action(name)) is not None:
                return a, c
        raise LookupError(f"no endpoint serves action {name}")

    def observable(self, name: str, version: str) -> tuple[ObservableDecl, EndpointClient]:
        """The declaration and endpoint of `name` at exactly `version`."""
        for c in self.clients:
            if c.manifest and (t := c.manifest.observable(name)) is not None and t.version == version:
                return t, c
        raise LookupError(f"no endpoint serves observable {name}@{version}")

    async def close(self) -> None:
        for c in self.clients:
            await c.close()
