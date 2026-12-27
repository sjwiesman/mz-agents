"""Objects that belong to one worker, such as the client of a service."""

import asyncio
from collections.abc import Callable
from threading import Lock
from weakref import WeakKeyDictionary


class per_worker[T]:
    """Make one object for each worker, when it first needs it.

        import httpx

        shipping = per_worker(lambda: httpx.AsyncClient(base_url="https://shipping.example"))

        @app.action(key="id")
        async def ship(ctx: ActionCtx, order: Order) -> str:
            response = await shipping().post("/parcels", json={"operation": ctx.id, "sku": order.sku})
            return response.raise_for_status().text

    The workers of a process have an event loop each, and an async client belongs to the loop that first uses it.
    Two loops that share one mostly work, and sometimes hang. With this the code is right for any --workers.
    """

    def __init__(self, make: Callable[[], T]):
        self._make = make
        self._made: WeakKeyDictionary[asyncio.AbstractEventLoop, T] = WeakKeyDictionary()
        self._lock = Lock()

    def __call__(self) -> T:
        """The object of the worker that runs this code. Call it in a handler."""
        loop = asyncio.get_running_loop()
        with self._lock:
            if loop in self._made:
                return self._made[loop]
        # Nothing else runs in this loop meanwhile, so it makes only one.
        made = self._make()
        with self._lock:
            self._made[loop] = made
        return made
