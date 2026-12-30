"""What a DDIR runtime of Materialize reads, and how the engine's program sees it.

The runtime reads the views and tables themselves. A manifest names the columns that it takes from each, and the
runtime spells them as JSON or text. This module writes the DDIR that turns them into the inputs of inputs.ddp.
For a view app.orders with the key id and an integer column boxes:

    input view_app_orders : (Option(Text), (Option(Json), Option(Json)));

    a row of the view       what the program gets
    id A17, boxes 3         rows    (app.orders, A17) -> {"boxes":3,"id":"A17"}
                            facts   (app.orders, A17) -> (app.orders.boxes/A17, 3)
    id NULL                 blocked_sources   app.orders -> ()

So rows go from Materialize into the dataflow without passing through the engine. The engine follows the same
collections for two reasons. It needs a cut at each time at which one of them changes. And it reads some rows
itself, see Translator.

The program depends on the views that an application declares, and on nothing else of a build. A runtime keeps its
first program for good, so another build can take over if it declares the same views with the same columns.
"""

import json
import re
from base64 import b64encode
from collections import Counter
from collections.abc import Iterable, Iterator
from typing import Any, NamedTuple

from mz_workflows_contracts.schema_pb2 import Schema
from mz_workflows_contracts.values import alternatives, definitions, only

from .bridge import Cut
from .codec import Change, Update, checked
from .registration import genuine, transition
from .registry import Deployed
from .rules import fact

type Columns = list[tuple[str, str]]
# A view, a key and the JSON of each column with a list.
type Page = tuple[str, str, tuple[tuple[str, str], ...]]


class Source(NamedTuple):
    # schema.relation
    relation: str
    # The columns that the runtime takes, each with the type that the program sees.
    columns: Columns
    # What the program declares.
    shape: str


# The tables of deployment.sql. The dataflow takes retries as they are. The engine reads the others.
TABLES = {
    "mw_activations": Source(
        "mw.activations", [("n", "bigint"), ("fingerprint", "text")], "(Option(int), Option(Text))"
    ),
    "mw_deployment": Source(
        "mw.deployment", [("fingerprint", "text"), ("artifact", "text")], "(Option(Text), Option(Text))"
    ),
    "retries": Source("mw.retries", [("workflow", "text"), ("row_key", "text")], "(Owner, ())"),
    "mw_settlements": Source(
        "mw.settlements",
        [("operation", "text"), ("receipt", "json"), ("refusal", "text")],
        "(Text, (Option(Json), Option(Text)))",
    ),
}
# The column with the label of a review.
LABEL = "outcome"
# inputs.sql has the same bound for numbers in rules.
MAXIMUM = 10**15


def fields(view) -> list[str]:
    """The columns of a view in the order of its JSON, which sorts them."""
    return [field.name for field in only(view.row.root, definitions(view.row), "record").fields]


def integers(row: Schema) -> list[str]:
    """The columns that can hold a whole number. Rules can use any of them, and builds differ in which they do."""
    known = definitions(row)
    return [
        field.name
        for field in only(row.root, known, "record").fields
        if any(option.WhichOneof("kind") == "integer" for option in alternatives(field.type, known))
    ]


def lists(row: Schema) -> dict[str, int]:
    """The columns that can hold a list, with their positions."""
    known = definitions(row)
    return {
        field.name: i
        for i, field in enumerate(only(row.root, known, "record").fields)
        if any(option.WhichOneof("kind") == "list" for option in alternatives(field.type, known))
    }


def label(kind: str, relation: str) -> str:
    """The name of an input. Different relations always get different ones."""
    # Every other character becomes its code point, so that a_b.c and a.b_c do not meet.
    return f"{kind}_" + re.sub(r"[^a-z0-9.]", lambda m: f"_{ord(m[0]):x}_", relation).replace(".", "_")


def sources(deployed: Deployed) -> dict[str, Source]:
    """Every input of the runtime that is a relation, by name."""
    found = dict(TABLES)
    for view in deployed.views.values():
        names = fields(view)
        columns = [(view.key_column, "text"), *((name, "json") for name in names)]
        shape = ["Option(Json)"] * len(names)
        if LABEL in names:
            columns.append((LABEL, "text"))
            shape.append("Option(Text)")
        found[label("view", view.name)] = Source(view.name, columns, f"(Option(Text), ({', '.join(shape)}))")
        if view.readiness:
            ready = Source(view.readiness, [("ready", "boolean")], "(Option(int), ())")
            found[label("ready", view.readiness)] = ready
    return dict(sorted(found.items()))


# DDIR has no way to spell a quote in a string.
QUOTE = "34 enlist"


def _literal(text: str) -> str:
    if re.search(r'["\\\x00-\x1f\x7f]', text):
        raise ValueError(f"a DDIR runtime cannot read a relation or column with the name {text!r}")
    return f'"{text}"'


def _joined(parts: Iterable[str]) -> str:
    first, *rest = parts
    for part in rest:
        first = f"({first}, {part}) append"
    return first


def _object(names: list[str]) -> str:
    """The row as the JSON that jsonb_build_object makes, from its columns c0, c1 and so on."""
    parts = []
    for i, name in enumerate(names):
        parts += ['"{"' if i == 0 else '","', QUOTE, _literal(name), QUOTE, '":"', f"c{i}"]
    return _joined([*parts, '"}"'])


def layout(deployed: Deployed) -> tuple[dict[str, Source], list[str]]:
    """What a runtime fixes for good. Two builds can share a runtime if this is the same."""
    return sources(deployed), Adapter(deployed).text


class Adapter:
    """The DDIR between the relations and the inputs of inputs.ddp, ledger.ddp and admission.ddp."""

    def __init__(self, deployed: Deployed):
        # What the relations add to each input.
        self.parts: dict[str, list[str]] = {"rows": [], "blocked_sources": [], "facts": [], "labels": []}
        self.text = [
            "-- What Materialize feeds. sources.py writes this part for the views of the application.",
            *(f"input {name} : {source.shape};" for name, source in sources(deployed).items() if name != "retries"),
            "",
            "-- Only a running engine says what is constant. Before that nobody asks whether a source is ready.",
        ]
        relations = [
            label("ready", name) for name in sorted({view.readiness for view in deployed.views.values()} - {""})
        ]
        for name in relations:
            self.ready(name)
        for view in sorted(deployed.views.values(), key=lambda view: view.name):
            self.view(view)

    def let(self, name: str, value: str, adds_to: str = ""):
        self.text.append(f"let {name} = {value};")
        if adds_to:
            self.parts[adds_to].append(name)

    def ready(self, name: str):
        """A source is ready if this relation has exactly one row, and that row says so."""
        self.let(f"{name}_count", f'{name} | map((_, _) -> "{name}") | count')
        self.let(
            f"{name}_yes",
            f"{name} | filter((ready, _) -> ready match (None (_ -> 0), Some (v -> v)))"
            f' | map((_, _) -> ("{name}", ())) | distinct',
        )
        self.let(f"{name}_ready", f"{name}_count(source, 1) * {name}_yes(source, _) |- (source, ())")
        self.let(
            f"{name}_asked",
            f'constants | filter((name, _) -> (name, "") eq) | map((_, _) -> ("{name}", ())) | distinct',
        )
        self.let(f"{name}_missing", f"{name}_asked(source, _) * !{name}_ready(source, _) |- (source, ())")

    def view(self, view):
        name, source, names = label("view", view.name), _literal(view.name), fields(view)
        self.text.append(f"\n-- {view.name}")
        cells = [f"c{i}" for i in range(len(names))]
        values = [f'{cell} match (None (_ -> "null"), Some (v -> v))' for cell in cells]
        if LABEL in names:
            cells.append("label")
            values.append('label match (None (_ -> ""), Some (v -> v))')
        row = f"({', '.join(cells)})"
        self.let(
            f"{name}_all",
            f'{name} | map((k, {row}) -> (k match (None (_ -> (0, "")), Some (v -> (1, v))), ({", ".join(values)})))',
        )
        self.let(f"{name}_keyed", f"{name}_all | filter(((known, _), _) -> known) | map(((_, k), row) -> (k, row))")
        self.let(f"{name}_rows", f"{name}_keyed | map((k, {row}) -> (({source}, k), {_object(names)}))", "rows")
        # A row without a key could be any row, so nothing is known about this source.
        self.let(
            f"{name}_keyless",
            f"{name}_all | filter(((known, _), _) -> (known, 0) eq) | map((_, _) -> ({source}, ()))",
            "blocked_sources",
        )
        if view.readiness:
            missing = label("ready", view.readiness) + "_missing"
            self.let(f"{name}_unready", f"{missing} | map((_, _) -> ({source}, ()))", "blocked_sources")
        for i in map(names.index, integers(view.row)):
            # A string starts with a quote, which parse_int refuses, like a point and an exponent. It takes no minus.
            self.let(
                f"{name}_number{i}",
                f"""{name}_keyed
    | map((k, {row}) ->
        let parts = c{i} split "-" in
        let negative = (parts len, 2) eq in
        let n = (negative, parts) get parse_int match (Ok (n -> n), Err (_ -> -1)) in
        let sound = ((parts len, 2) le, (negative, ((0, parts) get, "") eq, 1) select,
            (n, 0) ge, (n, {MAXIMUM}) le) all in
        (sound, (k, (negative, (0, n) sub, n) select)))
    | filter((sound, _) -> sound)
    | map((_, (k, n)) -> (({source}, k), (({_literal(fact(view.name, names[i], ""))}, k) append, n)))""",
                "facts",
            )
        if LABEL in names:
            self.let(
                f"{name}_labels",
                f"""{name}_keyed
    | filter((_, {row}) -> ((0, c{names.index(LABEL)}) get, 34) eq)
    | map((k, {row}) -> (({source}, k), (label, {_object(names)})))""",
                "labels",
            )


def attach(program: str, deployed: Deployed) -> str:
    """Let the program take its rows from the relations, and from the engine only what no relation has."""
    adapter = Adapter(deployed)
    for name, parts in adapter.parts.items():
        [(line, alias, shape)] = re.findall(rf"^(input {name}(?: as (\w+))? : (.*);)$", program, re.M)
        total = " + ".join([f"{name}_fed", *parts])
        program = program.replace(line, f"input {name} as {name}_fed : {shape};\nlet {alias or name} = {total};")
    return program + "\n" + "\n".join(adapter.text) + "\n"


class Translator:
    """Turn changes of the relations into what the engine follows.

    The dataflow has the rows of the views already. The engine still needs these:

        mw.deployment     each build
        mw.activations    the build with the highest number, which is active
        mw.settlements    what people found out. recovery.py finds the action of each operation
        a page view       its items, because DDIR cannot take JSON apart
    """

    def __init__(self, deployed: Deployed):
        self.views = {label("view", view.name): view for view in deployed.views.values()}
        # Where each view has a list, which some build may use as a page.
        self.lists = {name: lists(view.row) for name, view in self.views.items()}
        self.builds: dict[str, Deployed] = {}
        self.activations: Counter[tuple[int, str]] = Counter()
        self.active: tuple[int, str] | None = None
        self.pages: Counter[Page] = Counter()

    def cut(self, time: int, changes: Counter[Change]) -> Cut:
        rows: list[Change] = []
        pages: Counter[Page] = Counter()
        for (name, row), n in changes.items():
            values: Any = row.value
            match name:
                case "mw_deployment" if n > 0:
                    fingerprint = checked(str, row.key)
                    artifact = bytes.fromhex(checked(str, values).removeprefix("\\x"))
                    self.builds[fingerprint] = genuine(fingerprint, artifact)
                    rows.append(("builds", Update((fingerprint, ""), b64encode(artifact).decode(), n)))
                case "mw_activations":
                    self.activations[checked((int, str), (row.key, values))] += n
                case "mw_settlements" if n:
                    receipt, refusal = values
                    answer = refusal or "it did not happen" if receipt is None else receipt
                    rows.append(("written", Update(row.key, (int(receipt is not None), answer), n)))
                case _ if self.lists.get(name) and row.key is not None:
                    cells = {column: values[i] or "null" for column, i in self.lists[name].items()}
                    pages[self.views[name].name, checked(str, row.key), tuple(cells.items())] += n
        self.pages.update(pages)
        rows.extend(self.members(self.active, pages))
        active = max((key for key, n in self.activations.items() if n > 0), default=None)
        if active is not None and active != self.active:
            rows.append(("active", Update((active[1], ""), active[0])))
            rows.extend(transition(self.members(self.active, self.pages), self.members(active, self.pages)))
            self.active = active
        self.pages = +self.pages
        return Cut(time, rows)

    def members(self, active: tuple[int, str] | None, pages: Counter[Page]) -> Iterator[Change]:
        """Every position of each page, including malformed members. admission.ddp checks the page as a whole."""
        if active is None:
            return
        for fn in self.builds[active[1]].specification.functions:
            if not fn.decision.HasField("page"):
                continue
            page = fn.decision.page
            for (view, key, cells), n in pages.items():
                if view != fn.decision.over or not n:
                    continue
                items = json.loads(dict(cells)[page.items])
                for position, item in enumerate(items if isinstance(items, list) else [], 1):
                    member = item.get(page.key) if isinstance(item, dict) else None
                    value = member if isinstance(member, str) else "", position, len(items)
                    copies = (Update((fn.name, key), value, 1 if n > 0 else -1) for _ in range(abs(n)))
                    yield from (("members", copy) for copy in copies)
