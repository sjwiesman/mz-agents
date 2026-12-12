"""The deployed manifests, and which code version serves what.

Which code versions exist is a fact of the engine: `deploy` stores each manifest and the set that is
deployed (`runtime.deploy`). A `Registry` holds that set, oldest first. Which workers serve a version now
is the dispatcher's business (`runtime.dispatch`): a pool is named by its code version.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass

from mz_workflows.protocol import Manifest, manifest_hash
from mz_workflows.protocol.models import ActionDecl, ObservableDecl, WorkflowDecl
from mz_workflows.runtime.watch import Park


@dataclass(frozen=True)
class Deployed:
    """One manifest of the deployed set: its hash, and the logical time it was first deployed at."""

    manifest: Manifest
    hash: str
    at: int = 0


class Undeployed(Park, LookupError):
    """No deployed code version serves the name. The work is parked: a deploy and a restart resume it."""


class Retired(Undeployed):
    """A case is assigned a code version that is no longer deployed. Its cases park, and what they
    maintain stays held, until a rollout moves them or they are cancelled."""


class Registry:
    """The deployed set, oldest first. One code version has one manifest in it. Lookups raise Undeployed
    when no deployed version serves the name."""

    def __init__(self, deployed: Iterable[Deployed | Manifest] = ()) -> None:
        self.deployed: list[Deployed] = [
            d if isinstance(d, Deployed) else Deployed(d, manifest_hash(d), i) for i, d in enumerate(deployed)
        ]
        self._by_version = {d.manifest.code_version: d.manifest for d in self.deployed}
        self._by_hash = {d.hash: d.manifest.code_version for d in self.deployed}

    @property
    def manifests(self) -> list[Manifest]:
        return [d.manifest for d in self.deployed]

    @property
    def versions(self) -> list[str]:
        return [d.manifest.code_version for d in self.deployed]

    def pool_of(self, digest: str) -> str | None:
        """The code version the manifest with hash `digest` is deployed as, or None."""
        return self._by_hash.get(digest)

    def manifest(self, code_version: str) -> Manifest:
        try:
            return self._by_version[code_version]
        except KeyError:
            raise Retired(f"code version {code_version} is not deployed: version retired") from None

    def serving(self, workflow: str) -> list[Manifest]:
        return [m for m in self.manifests if m.workflow(workflow) is not None]

    def version_for(self, workflow: str, assigned_version: str | None) -> str:
        """The code version that runs a case: its assigned version when that is deployed and serves the
        workflow, or the only version serving the workflow when no rollout assigns one. A case of a check
        or undo workflow whose assigned version does not serve it, or that no rollout assigns while several
        versions serve it, runs on the newest deployed version serving it, since it acts on effects any
        version may have declared. Raises Retired when the assigned version is not deployed, Undeployed
        when no version serves the workflow, and LookupError when several do and none is assigned."""
        candidates = self.serving(workflow)
        if assigned_version is not None and any(m.code_version == assigned_version for m in candidates):
            return assigned_version
        if candidates and self._serves_effects(candidates[-1].workflow(workflow)):
            return candidates[-1].code_version
        if assigned_version is not None:
            raise Retired(f"no deployed version serves {workflow} at {assigned_version}: version retired")
        if not candidates:
            raise Undeployed(f"no deployed version serves workflow {workflow}")
        if len(candidates) != 1:
            raise LookupError(f"{len(candidates)} versions serve {workflow}; add a rollout row to choose one")
        return candidates[0].code_version

    @staticmethod
    def _serves_effects(wf: WorkflowDecl | None) -> bool:
        return wf is not None and (wf.check is not None or wf.undo is not None)

    def single_versions(self) -> dict[str, str]:
        """Each workflow a user declared (not a check or undo workflow) that exactly one deployed version
        serves, with that version."""
        served: dict[str, list[str]] = {}
        for m in self.manifests:
            for w in m.workflows:
                if not self._serves_effects(w):
                    served.setdefault(w.name, []).append(m.code_version)
        return {w: vs[0] for w, vs in served.items() if len(vs) == 1}

    def workflow(self, name: str) -> WorkflowDecl:
        """The declaration from the oldest deployed manifest that has the workflow. Every code version
        declares the same case source, as EngineSchema.from_manifests requires."""
        for m in self.manifests:
            if (w := m.workflow(name)) is not None:
                return w
        raise Undeployed(f"no deployed version serves workflow {name}")

    def action(self, name: str, code_version: str | None = None) -> tuple[ActionDecl, str]:
        """The declaration of action `name` and the code version whose workers run it: `code_version`
        when it is deployed and declares the action, else the newest deployed version that does."""
        chosen = self._by_version.get(code_version) if code_version is not None else None
        for m in ([chosen] if chosen is not None else []) + self.manifests[::-1]:
            if (a := m.action(name)) is not None:
                return a, m.code_version
        raise Undeployed(f"no deployed version declares action {name}")

    def observable(self, name: str, version: str, code_version: str | None = None) -> tuple[ObservableDecl, str]:
        """The declaration of observable `name` at exactly `version` and the code version whose workers
        run it: `code_version` when it is deployed and declares it, else the newest deployed version
        that does."""
        chosen = self._by_version.get(code_version) if code_version is not None else None
        for m in ([chosen] if chosen is not None else []) + self.manifests[::-1]:
            if (t := m.observable(name)) is not None and t.version == version:
                return t, m.code_version
        raise Undeployed(f"no deployed version declares observable {name}@{version}")

    def actions_of(self, code_version: str) -> list[str]:
        """The actions the manifest of `code_version` declares."""
        m = self._by_version.get(code_version)
        return [] if m is None else [a.name for a in m.actions]
