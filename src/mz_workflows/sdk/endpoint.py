"""The declarations one version of your code offers, which workers serve to the runtime.

    endpoint = Endpoint([wf], actions=[refund], observables=[track], views=[orders], code_version="v1")
    serve(endpoint, runtime="ws://localhost:8766")

An endpoint never connects to Materialize. `mz-workflows deploy` stores its manifest in the engine, and a
worker serving it (`mz_workflows.sdk.worker`) connects to the runtime, which sends it invocations,
observations and acts.
"""

from __future__ import annotations

import hashlib
import os
import sys
from collections import Counter
from collections.abc import Sequence
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path

from mz_workflows.protocol.canonical import PROTOCOL_VERSION
from mz_workflows.protocol.models import Manifest, SdkInfo
from mz_workflows.sdk.declarations import _UNTYPED, Action, Observable, View, Workflow
from mz_workflows.sdk.errors import UsageError
from mz_workflows.sdk.timescale import scale
from mz_workflows.sdk.virtual import check_workflows, undo_workflows, world_views

BUILD_ENV = "MZ_WORKFLOWS_BUILD"
_digests: dict[str, str] = {}


def source_digest(module: str) -> str:
    """The SHA-256, in hex, of the source files of `module`'s top-level package, sorted by path: every
    `.py` file under the package, or the module's own file when it is in no package. It covers the app's
    own code and no third-party package. A module with no source file hashes to its name alone."""
    top = module.partition(".")[0]
    if top in _digests:
        return _digests[top]
    mod = sys.modules.get(top)
    h = hashlib.sha256(top.encode("utf-8"))
    files: list[tuple[str, Path]] = []
    for root in getattr(mod, "__path__", None) or ():
        files += [(p.relative_to(root).as_posix(), p) for p in Path(root).rglob("*.py")]
    file = getattr(mod, "__file__", None)
    if not files and file:
        path = Path(file)
        files = [(path.name, path)]
    for name, path in sorted(files):
        h.update(name.encode("utf-8") + b"\0")
        h.update(path.read_bytes())
    _digests[top] = h.hexdigest()
    return _digests[top]


def _sdk_version() -> str:
    try:
        return version("mz-workflows")
    except PackageNotFoundError:  # pragma: no cover - running from a source tree
        return "0.0.0"


class Endpoint:
    """The workflows, actions, observables and views that one version of your code offers.

    Every action, observable and view a workflow uses must be listed here. `code_version`
    names this version of the code: the runtime records it on every run, and a
    worker refuses work for any other version. Change it whenever
    workflow behavior changes.

    The manifest also carries `build`, which identifies the code itself, bodies included:
    `$MZ_WORKFLOWS_BUILD` when set (a git SHA or an image digest), else a digest of the source
    files of the top-level package of the module that constructs the Endpoint. The runtime accepts
    a worker only when its manifest, build included, is deployed, so a changed body needs a deploy
    even under the same `code_version`.

    Raises UsageError at construction if a workflow does not have exactly one
    `@wf.run` body, two views key a relation differently, an action's `undo=`
    is not served, or an annotation cannot be resolved, rather than on the
    first request that needs it.
    """

    def __init__(
        self,
        workflows: Sequence[Workflow],
        *,
        actions: Sequence[Action] = (),
        observables: Sequence[Observable] = (),
        views: Sequence[View] = (),
        code_version: str,
    ) -> None:
        self.workflows = list(workflows)
        self.actions = list(actions)
        self.views = list(dict.fromkeys(views))
        # Raises at startup, not on the first read, if two views key a relation differently.
        self.relations = world_views(self.views, self.workflows)
        self.observables = list(observables)
        # By name. The first declaration of a name wins.
        self._actions = {a.name: a for a in reversed(self.actions)}
        self._observables = {t.name: t for t in reversed(self.observables)}
        unserved = sorted(
            f"{a.name} -> {a.undo.name}"
            for a in self.actions
            if a.undo is not None and a.undo.name not in self._actions
        )
        if unserved:
            raise UsageError(f"undo actions are not served: {unserved}; pass them in actions=")
        unserved = sorted(
            f"{a.name} -> {a.update.name}"
            for a in self.actions
            if a.update is not None and a.update.name not in self._actions
        )
        if unserved:
            raise UsageError(f"update actions are not served: {unserved}; pass them in actions=")
        mismatched = sorted(
            f"{a.name} -> {a.update.name}"
            for a in self.actions
            if a.update is not None
            and _UNTYPED not in (a.result_type, a.update.result_type)
            and a.result_type != a.update.result_type
        )
        if mismatched:
            raise UsageError(
                f"update actions return another type than the action they update: {mismatched}; an update's "
                f"result becomes the effect's, which a later update or undo is built from"
            )
        checks = [c for a in self.actions for c in check_workflows(a)]
        unique_actions = [self._actions[name] for name in dict.fromkeys(a.name for a in self.actions)]
        undos = undo_workflows(unique_actions)
        self.virtual_workflows = [*checks, *undos]
        served = [*self.workflows, *self.virtual_workflows]
        self._workflows = {w.name: w for w in reversed(served)}
        counts = Counter(w.name for w in served)
        clash = sorted(name for name, count in counts.items() if count > 1)
        if clash:
            raise UsageError(f"workflow names {clash} are declared twice")
        self.code_version = code_version
        # The module constructing the endpoint: its top-level package is what the build digest covers.
        self._module: str = sys._getframe(1).f_globals.get("__name__", "__main__")
        self._manifests: dict[float, Manifest] = {}
        # Resolve every body and annotation now, so a workflow without exactly one
        # body or a type that cannot be resolved fails at startup rather than in
        # the first request that needs it.
        for w in self._workflows.values():
            _ = w.input_type
        for a in self.actions:
            _ = a.args_type
        for t in self.observables:
            _ = t.param_types, t.result_type

    def workflow(self, name: str) -> Workflow | None:
        return self._workflows.get(name)

    def children_of(self, wf: Workflow) -> list[str]:
        """The workflows `wf` may start with `ctx.child`."""
        if wf.is_check or wf._undo_of is not None:
            return []
        return wf.origin.children(self.workflows)

    def action(self, name: str) -> Action | None:
        return self._actions.get(name)

    def observable(self, name: str) -> Observable | None:
        return self._observables.get(name)

    def build(self) -> str:
        """What identifies this build of the code: `$MZ_WORKFLOWS_BUILD`, else `source_digest` of the
        module that constructed the endpoint."""
        return os.environ.get(BUILD_ENV) or source_digest(self._module)

    def manifest(self) -> Manifest:
        """The declarations the runtime deploys from, built once per time scale
        (durations in it scale under Simulation)."""
        manifest = self._manifests.get(scale())
        if manifest is None:
            manifest = self._manifests[scale()] = Manifest(
                protocol=PROTOCOL_VERSION,
                sdk=SdkInfo(name="mz-workflows-python", version=_sdk_version()),
                code_version=self.code_version,
                build=self.build(),
                workflows=[
                    w.decl(actions=self.actions, observables=self.observables, children=self.children_of(w))
                    for w in [*self.workflows, *self.virtual_workflows]
                ],
                views=self.relations,
                actions=[a.decl() for a in self.actions],
                observables=[t.decl() for t in self.observables],
            )
        return manifest


def load_endpoint(target: str) -> Endpoint:
    """Imports the Endpoint named `module:attr`, with the working directory on `sys.path`. Raises
    ValueError for a target of another shape, or that names something other than an Endpoint."""
    import importlib

    module, _, attr = target.partition(":")
    if not module or not attr:
        raise ValueError(f"{target!r} is not module:ENDPOINT, for example examples.workflows.refunds.app:ENDPOINT")
    if os.getcwd() not in sys.path:
        sys.path.insert(0, os.getcwd())
    endpoint = getattr(importlib.import_module(module), attr, None)
    if not isinstance(endpoint, Endpoint):
        raise ValueError(f"{target} is a {type(endpoint).__name__}, not an Endpoint")
    return endpoint
