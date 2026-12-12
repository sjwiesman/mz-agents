"""A persistent sequence of JSON values, identified by its contents and stored as shared objects."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Sequence
from contextvars import ContextVar
from typing import Any, overload

from mz_workflows.protocol.objects import Ref, from_wire, object_id, ref_of, to_wire
from mz_workflows.sdk.errors import NeedKeys

# Returns the object of an ID, in wire form, or raises (NeedKeys in a run) when it is not known yet.
Loader = Callable[[str], Any]


class ObjectSpace:
    """Where the objects of one run come from and go: `out` collects, in wire form, every object of every
    History the run stored, and `load` reads an object by ID from `out` or else from `store`."""

    def __init__(self, store: Loader) -> None:
        self._store = store
        self.out: dict[str, Any] = {}

    def load(self, oid: str) -> Any:
        return self.out[oid] if oid in self.out else self._store(oid)

    def store(self, history: History) -> dict[str, str]:
        """Collects the objects `history` was built of in this process. Returns its reference."""
        for oid, obj in history.objects().items():
            if oid not in self.out:
                self.out[oid] = to_wire(obj)
        return {"$ref": history.oid}


# The object space of the run in progress, if any.
SPACE: ContextVar[ObjectSpace | None] = ContextVar("mz_workflows_objects", default=None)


def space() -> ObjectSpace:
    """The object space of the run in progress. Raises RuntimeError outside a run."""
    current = SPACE.get()
    if current is None:
        raise RuntimeError("a History is stored and read back only inside a workflow run")
    return current


class _Tree:
    """A perfect binary tree of `size` leaves, a power of two, and its object ID. A tree read from the
    store holds only its ID until it is visited: `_open` then loads its object. `fresh` marks a tree
    this process built, whose object the store may not have yet."""

    __slots__ = ("fresh", "leaf", "left", "loader", "oid", "opened", "right", "size")

    def __init__(
        self,
        size: int,
        oid: str,
        *,
        leaf: Any = None,
        left: _Tree | None = None,
        right: _Tree | None = None,
        loader: Loader | None = None,
    ) -> None:
        self.size, self.oid, self.leaf, self.left, self.right = size, oid, leaf, left, right
        self.loader = loader
        self.fresh = loader is None
        self.opened = loader is None

    def _open(self) -> None:
        if self.opened:
            return
        assert self.loader is not None
        obj = from_wire(self.loader(self.oid))
        if not isinstance(obj, list) or object_id(obj) != self.oid:
            raise ValueError(f"object {self.oid} is not the history node its ID names")
        if len(obj) == 2 and obj[0] == "leaf" and self.size == 1:
            self.leaf = to_wire(obj[1])
        elif len(obj) == 3 and obj[0] == "node" and self.size > 1:
            half = self.size // 2
            self.left = _Tree(half, obj[1].oid, loader=self.loader)
            self.right = _Tree(half, obj[2].oid, loader=self.loader)
        else:
            raise ValueError(f"object {self.oid} is not a history node of {self.size} values")
        self.opened = True

    def children(self) -> tuple[_Tree, _Tree] | None:
        self._open()
        if self.left is None or self.right is None:
            return None
        return self.left, self.right

    def value(self) -> Any:
        self._open()
        return self.leaf

    def items(self) -> Iterator[Any]:
        kids = self.children()
        if kids is None:
            yield self.leaf
            return
        yield from kids[0].items()
        yield from kids[1].items()

    def last(self, n: int) -> list[Any]:
        """Its last `n` leaves, oldest first, visiting only the subtrees that hold them."""
        if n >= self.size:
            return list(self.items())
        kids = self.children()
        assert kids is not None  # n < size, so not a leaf.
        left, right = kids
        if n <= right.size:
            return right.last(n)
        return left.last(n - right.size) + list(right.items())

    def object(self) -> Any:
        """The object this tree's ID is the content ID of. Only a fresh tree is asked."""
        if self.left is None or self.right is None:
            return ["leaf", from_wire(self.leaf)]
        return ["node", Ref(self.left.oid), Ref(self.right.oid)]


def _open_all(trees: Iterable[_Tree]) -> None:
    """Opens every tree under `trees`, a level at a time. A level whose objects a loader is missing raises
    one NeedKeys naming all of them, so a whole history is loaded in as many fetches as it has levels."""
    level = list(trees)
    while level:
        missing: list[str] = []
        below: list[_Tree] = []
        for tree in level:
            try:
                kids = tree.children()
            except NeedKeys as e:
                missing += e.keys
                continue
            if kids is not None:
                below += kids
        if missing:
            raise NeedKeys(missing)
        level = below


def _leaf(value: Any) -> _Tree:
    from mz_workflows.sdk.jsonable import to_json

    value = to_json(value)
    return _Tree(1, object_id(["leaf", from_wire(value)]), leaf=value)


def _join(left: _Tree, right: _Tree) -> _Tree:
    return _Tree(left.size * 2, object_id(["node", Ref(left.oid), Ref(right.oid)]), left=left, right=right)


class History(Sequence[Any]):
    """An immutable sequence of JSON values that shares its structure with the histories it grew from.

    Its values are held as JSON, as `to_json` gives them. It is a list of perfect binary trees with
    decreasing sizes, one per bit of its length, so its shape depends on its length alone, and its `oid` on
    its contents alone: two histories holding the same values have one ID, however they were built.
    `append` and `extend` return a new History in time logarithmic in the length per value, and leave this
    one as it was. `tail(n)` reads the last `n` values without visiting the rest.

    A workflow stores a History as a reference to its root object, and a run reports only the objects
    it built. A History read back loads its root alone: appending needs nothing more, and reading a value
    loads the objects on the path to it."""

    __slots__ = ("_loader", "_n", "_oid", "_p")

    def __init__(self, values: Iterable[Any] = ()) -> None:
        self._p: tuple[_Tree, ...] | None = ()
        self._n = 0
        self._oid: str | None = None
        self._loader: Loader | None = None
        for v in values:
            self._push(_leaf(v))

    @classmethod
    def load(cls, oid: str, loader: Loader) -> History:
        """The history whose root object has ID `oid`, reading objects through `loader`. The root is read
        when the history is first used for more than its ID. Raises ValueError then when the object is not a
        history root with that ID."""
        out = cls()
        out._p, out._oid, out._loader = None, oid, loader
        return out

    def _open(self) -> tuple[tuple[_Tree, ...], int]:
        if self._p is None:
            assert self._oid is not None and self._loader is not None
            oid, loader = self._oid, self._loader
            root = from_wire(loader(oid))
            if (
                not isinstance(root, list)
                or len(root) != 3
                or root[0] != "history"
                or not isinstance(root[2], list)
                or object_id(root) != oid
            ):
                raise ValueError(f"object {oid} is not the history root its ID names")
            size, peaks = int(root[1]), root[2]
            sizes = [1 << b for b in reversed(range(size.bit_length())) if size >> b & 1]
            if len(sizes) != len(peaks) or not all(isinstance(r, Ref) for r in peaks):
                raise ValueError(f"history root {oid} does not hold one tree per bit of {size}")
            self._p = tuple(_Tree(s, r.oid, loader=loader) for s, r in zip(sizes, peaks, strict=True))
            self._n = size
        return self._p, self._n

    @property
    def _peaks(self) -> tuple[_Tree, ...]:
        return self._open()[0]

    @_peaks.setter
    def _peaks(self, peaks: tuple[_Tree, ...]) -> None:
        self._p = peaks

    @property
    def _size(self) -> int:
        return self._open()[1]

    @_size.setter
    def _size(self, size: int) -> None:
        self._n = size

    def _push(self, tree: _Tree) -> None:
        peaks = list(self._peaks)
        while peaks and peaks[-1].size == tree.size:
            tree = _join(peaks.pop(), tree)
        peaks.append(tree)
        self._peaks = tuple(peaks)
        self._size += 1
        self._oid = None

    def append(self, value: Any) -> History:
        """A history of these values followed by `value`."""
        out = History()
        out._peaks, out._size = self._peaks, self._size
        out._push(_leaf(value))
        return out

    def extend(self, values: Iterable[Any]) -> History:
        """A history of these values followed by `values`."""
        out = History()
        out._peaks, out._size = self._peaks, self._size
        for v in values:
            out._push(_leaf(v))
        return out

    def trees(self) -> list[tuple[str, int]]:
        """The ID and size of each tree the history is made of, largest first. A history that grows keeps
        its trees until appends merge them: `History.tree` reads one back."""
        return [(t.oid, t.size) for t in self._peaks]

    @classmethod
    def tree(cls, oid: str, size: int, loader: Loader) -> History:
        """The history of the values of one tree from `trees`, read through `loader`."""
        if size <= 0 or size & (size - 1):
            raise ValueError(f"a history tree holds a power of two values, not {size}")
        out = cls()
        out._p, out._n = (_Tree(size, oid, loader=loader),), size
        return out

    def take(self, n: int) -> History:
        """A history of the first `n` values, sharing every tree it can with this one: of the trees on
        the path to value `n`, only those that hold values on both sides of it are opened."""
        out = History()
        left = max(0, min(n, self._size))
        for tree in self._peaks:
            while left and tree.size > left:
                kids = tree.children()
                assert kids is not None
                if kids[0].size <= left:
                    out._push_tree(kids[0])
                    left -= kids[0].size
                    tree = kids[1]
                else:
                    tree = kids[0]
            if not left:
                break
            out._push_tree(tree)
            left -= tree.size
        return out

    def _push_tree(self, tree: _Tree) -> None:
        """Appends a whole perfect tree no larger than the smallest tree held."""
        self._peaks = (*self._peaks, tree)
        self._size += tree.size
        self._oid = None

    def tail(self, n: int) -> list[Any]:
        """The last `n` values, oldest first, or all of them when there are fewer."""
        out: list[Any] = []
        for tree in reversed(self._peaks):
            if n <= 0:
                break
            out = tree.last(n) + out
            n -= tree.size
        return out

    def materialize(self) -> list[Any]:
        """Every value, oldest first."""
        _open_all(self._peaks)
        return [v for tree in self._peaks for v in tree.items()]

    @property
    def oid(self) -> str:
        """The content ID of the whole history. Reads nothing for a history loaded and not used."""
        if self._oid is None:
            self._oid = object_id(self.root())
        return self._oid

    def root(self) -> Any:
        """The object the history's ID is the content ID of: its length and its trees, largest first."""
        return ["history", self._size, [Ref(t.oid) for t in self._peaks]]

    def objects(self) -> dict[str, Any]:
        """The objects this process built that the history is made of, by ID, its root included. A tree
        read from the store is left out, with everything under it, and so is the root of a history loaded
        and not used."""
        if self._p is None:
            return {}
        out: dict[str, Any] = {self.oid: self.root()}
        stack = [t for t in self._peaks if t.fresh]
        while stack:
            tree = stack.pop()
            if tree.oid in out:
                continue
            out[tree.oid] = tree.object()
            stack += [t for t in (tree.left, tree.right) if t is not None and t.fresh]
        return out

    def __len__(self) -> int:
        return self._size

    @classmethod
    def __get_pydantic_core_schema__(cls, source: Any, handler: Any) -> Any:
        from pydantic_core import core_schema

        return core_schema.no_info_plain_validator_function(_validate)

    @classmethod
    def __get_pydantic_json_schema__(cls, schema: Any, handler: Any) -> dict[str, Any]:
        return {"type": "array"}

    @overload
    def __getitem__(self, i: int) -> Any: ...
    @overload
    def __getitem__(self, i: slice) -> list[Any]: ...

    def __getitem__(self, i: int | slice) -> Any:
        if isinstance(i, slice):
            return self.materialize()[i]
        j = i + self._size if i < 0 else i
        if not 0 <= j < self._size:
            raise IndexError(f"history index {i} out of range for {self._size} values")
        for tree in self._peaks:
            if j < tree.size:
                while (kids := tree.children()) is not None:
                    half = tree.size // 2
                    tree, j = (kids[0], j) if j < half else (kids[1], j - half)
                return tree.value()
            j -= tree.size
        raise AssertionError("unreachable: the index is in range")

    def __iter__(self) -> Iterator[Any]:
        _open_all(self._peaks)
        for tree in self._peaks:
            yield from tree.items()

    def __eq__(self, other: object) -> bool:
        if isinstance(other, History):
            return self.oid == other.oid
        if isinstance(other, Sequence) and not isinstance(other, str):
            return self.materialize() == list(other)
        return NotImplemented

    __hash__ = None  # type: ignore[assignment]

    def __repr__(self) -> str:
        return f"History(len={self._size}, oid={self.oid[:12]})"


def _validate(value: Any) -> History:
    """A History from what a model field holds: a History, a reference read back in a run, or a list."""
    if isinstance(value, History):
        return value
    if (oid := ref_of(value)) is not None:
        return History.load(oid, space().load)
    if isinstance(value, Sequence) and not isinstance(value, str | bytes):
        return History(value)
    raise ValueError(f"a History is built from a list, not {type(value).__name__}")
