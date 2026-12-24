"""Names that the SDK and runtime import but a lesson never uses: the database, sockets and greenlets."""

import sys
from types import ModuleType


class Unused:
    def __init__(self, *args, **kwargs):
        raise RuntimeError("a page has no database, sockets or greenlets")


for module, names in {
    "psycopg": ("AsyncConnection", "Connection"),
    "psycopg.sql": ("SQL", "Composed", "Identifier"),
    "psycopg.errors": (),
    "websockets": (),
    "websockets.asyncio": (),
    "websockets.asyncio.server": ("ServerConnection", "serve"),
    "websockets.asyncio.client": ("connect",),
    "greenlet": ("getcurrent", "greenlet"),
}.items():
    stub = sys.modules[module] = ModuleType(module)
    stub.__path__ = []
    for name in names:
        setattr(stub, name, type(name, (Unused,), {}))
    parent, _, child = module.rpartition(".")
    if parent:
        setattr(sys.modules[parent], child, stub)
