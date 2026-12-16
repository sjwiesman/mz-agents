"""A submitted request can name only a checked, read-only graph."""

import pytest

from mz_workflows import App, Ctx, Current, DecisionCtx, Pending, Result
from mz_workflows.ddir.admission import project
from mz_workflows.ddir.codec import Update
from tests.ddir.freight import Load, Receipt, Submission, Terms, build


def test_authority_is_typed_and_part_of_the_manifest():
    app, _, _ = build()
    plain, _, _ = build(guard=False)
    assert app.manifest != plain.manifest
    assert app.manifest == build()[0].manifest
    producer = app.functions["plan"]
    requests = app.views["app.requests"]
    for guard in (
        Current(producer, "terms", "terms"),
        Current(producer, "load", "load"),
        Current(plain.functions["plan"], "load", "terms"),
    ):
        with pytest.raises(ValueError, match="Current"):
            app.decision(over=requests, requires=guard)
    decision = app.functions["authorize"]
    assert not decision.allows_pending("app.votes", "approved", ["rejected"])
    assert not decision.allows_pending("app.votes", "superseded", ["superseded"])
    assert decision.allows_pending("app.votes", "approved", ["superseded"])


def test_authority_rejects_transitive_writes_and_terminal_inputs():
    app, _, _ = build()
    loads = app.views["app.loads"]
    requests = app.views["app.requests"]
    authorize = app.functions["authorize"]

    @app.workflow(over=loads, commit=[app.actions["ship"]])
    async def writer(ctx: Ctx, load: Load) -> Terms | None:
        return None

    for dependency in [writer, authorize, authorize.results, authorize.pending]:

        async def check(ctx: Ctx, load: Load) -> Terms | None:
            return None

        check.__name__ = "check_" + str(len(app.functions))
        producer = app.workflow(over=loads, reads=[dependency])(check)
        with pytest.raises(ValueError, match="Current"):
            app.decision(over=requests, requires=Current(producer, "load", "terms"))


def test_decision_views_are_bound_only_when_used():
    app, _, _ = build()
    decision = app.functions["authorize"]
    assert decision.pending.name not in app.views
    assert decision.pending.model is Pending[Submission]
    assert decision.results.model is Result[Receipt]

    @app.decision(over=decision.pending)
    def audit(ctx: DecisionCtx, review: Pending[Submission]) -> str:
        return ctx.finalize(review.request.load)

    assert app.views[decision.pending.name] is decision.pending
    with pytest.raises(ValueError, match="foreign"):
        App("other").decision(over=decision.pending)(lambda ctx, review: review.key)


@pytest.mark.parametrize("raw", ["{}", '{"load":"","terms":{"service":"rail","cost":40}}'])
def test_malformed_request_never_becomes_unguarded(raw):
    app, _, _ = build()
    for diff in [1, -1]:
        rows = project(app, [("rows", Update(("app.requests", "Q"), raw, diff))], 1)
        assert {name for name, _ in rows} == {"accesses"}
