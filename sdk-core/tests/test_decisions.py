"""Drive clocks, timers and decisions through native Rust and Wasm.

Expected frames come from the wire contract. The Python core checks the same proposals as a second opinion.
"""

from collections.abc import Generator
from contextlib import contextmanager
from typing import Any

import pytest
from test_effects import TARGET, Exchange, frame

from mz_workflows_contracts import (
    application_pb2 as app_pb,
    check_rules,
    encode_application,
    rules_pb2 as rules,
    schema_pb2 as schema,
)
from mz_workflows_contracts.application import MAX_NUMBER, Names
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_core.invocation import Invocation
from tests.protocol.traces import app, traces

# Materialize does not write canonical JSON. A callback and its policy both get these exact bytes.
ROW = '{ "zone" : "West" }'
YES, NO = '"yes"', '"no"'
TEXT = schema.Type(text=schema.Text())


def record(**fields: schema.Type) -> schema.Type:
    items = [schema.Field(name=name, type=of) for name, of in sorted(fields.items())]
    return schema.Type(record=schema.Record(fields=items))


def application() -> app_pb.Application:
    """The traced application with a plain decision, one with rules and one that settles a page."""
    spec = app_pb.Application.FromString(app.build_artifact())
    spec.pools.add(name="trucks", fixed=5)
    pages = record(items=schema.Type(list=schema.List(item=record(id=TEXT))))
    spec.views.add(name="app.pages", key_column="id", row=schema.Schema(root=pages))
    spec.views.add(name="app.votes", key_column="id", row=schema.Schema(root=record(outcome=TEXT)))
    spec.views.sort(key=lambda view: view.name)
    text = schema.Schema(root=TEXT)
    texts = schema.Schema(root=schema.Type(list=schema.List(item=TEXT)))
    page = app_pb.Page(items="items", key="id", limit=10)
    ruled = app_pb.Decision(over="app.orders", rules=app_pb.RuleSettings())
    views = ["app.rates", "app.votes"]
    spec.functions.extend(
        [
            app_pb.Function(name="offer", decision=app_pb.Decision(over="app.orders"), views=views, result=text),
            app_pb.Function(name="award", decision=ruled, views=views, result=text),
            app_pb.Function(
                name="settle", decision=app_pb.Decision(over="app.pages", page=page), views=views, result=texts
            ),
        ]
    )
    spec.functions.sort(key=lambda fn: fn.name)
    return spec


@contextmanager
def session(host, engines) -> Generator[Exchange]:
    exchange = Exchange(host, engines, encode_application(application()))
    try:
        yield exchange
    finally:
        exchange.close()


def start(worker: Exchange, fn: str, *, epoch: int = 10, args: str = ROW) -> int:
    run = worker.step("run", frame=frame(epoch, invoke=pb.Invoke(owner=f"{fn}:A", fn=fn, args=args)))
    assert (run.fn, run.args) == (fn, args)
    return run.token


def last(*facts: pb.Fact, first: int = 1, epoch: int = 10) -> list[pb.Frame]:
    """The last batch of a job and its finish."""
    batch = pb.Batch(first=first, facts=facts)
    return [frame(epoch, batch=batch), frame(epoch, finish=pb.Finish(count=first + len(facts) - 1))]


def ended(**outcome: Any) -> pb.Fact:
    return pb.Fact(end=pb.End(**outcome))


def reject(worker: Exchange, code: str | None = None, **operation: Any):
    """The input is refused without frames. Name the code only where host.proto settles which one it is."""
    refusal = worker.step("rejected", **operation)
    (fields,) = operation.values()
    assert refusal.token == fields["token"]
    assert refusal.code != worker.host.Rejected.CODE_UNSPECIFIED
    if code is not None:
        assert refusal.code == getattr(worker.host.Rejected, code)


def oracle(fn: str, final: pb.Final) -> pb.Batch | None:
    """What the Python core sends for a proposal."""
    core = Invocation(Names.of(application()), fn, ROW, read_at=10)
    core.decide(core.root.call, final)
    return core.take()


def review(**changes: Any) -> dict[str, Any]:
    return {"pending": {"source": "app.votes", "accept": "yes", "release": {"no": NO}} | changes}


# Clocks and timers


def test_the_clock_is_the_epoch(host, engines):
    """Read it in a workflow and in the compute that it calls. The fact stream shows no trace of that."""
    _, (_, invoke), (_, lookup), (_, miss), (_, fetch), (_, row), (_, end), (_, finish) = traces()[
        "nested call and repeat"
    ]
    with session(host, engines) as worker:

        def now(token: int):
            assert worker.step("resume", clock=dict(token=token)) == host.Resume(token=token, read_at_ms=10)

        root = worker.step("run", frame=invoke).token
        now(root)
        now(root)
        request = dict(token=root, fn="price", args='["West"]')
        worker.step("await_reply", lookup, call=request)
        reject(worker, "CODE_UNEXPECTED_INPUT", clock=dict(token=root))
        reject(worker, "CODE_UNEXPECTED_INPUT", sleep=dict(token=root, deadline_ms=99))
        child = worker.step("run", frame=miss).token
        now(child)
        reject(worker, "CODE_INACTIVE_TOKEN", clock=dict(token=root))
        reject(worker, "CODE_INACTIVE_TOKEN", sleep=dict(token=root, deadline_ms=99))
        worker.step("await_reply", fetch, read=dict(token=child, source="app.rates", key="West"))
        worker.step("resume", frame=row)
        assert worker.step("resume", complete=dict(token=child, result="4")).value == "4"
        reject(worker, "CODE_INACTIVE_TOKEN", clock=dict(token=child))
        assert worker.step("resume", call=request).value == "4"
        now(root)
        worker.step("idle", end, finish, complete=dict(token=root, result="8"))


@pytest.mark.parametrize("deadline", [-1, 0, 9, 10])
def test_a_due_timer_goes_on(host, engines, deadline):
    with session(host, engines) as worker:
        token = start(worker, "total")
        # A timer has no value and does not reveal the clock.
        assert worker.step("resume", sleep=dict(token=token, deadline_ms=deadline)) == host.Resume(token=token)
        worker.step("idle", *last(ended(result="8")), complete=dict(token=token, result="8"))


def test_a_timer_suspends_and_replays(host, engines):
    """What the workflow asked for before it sleeps goes out now. It runs from the top when the time comes."""
    declared = pb.Fact(declare=pb.Declaration(action="book", kind="commit", payload=TARGET))
    with session(host, engines) as worker:
        token = start(worker, "ship")
        request = dict(action="book", target=TARGET)
        worker.step("resume", declare=dict(token=token, **request))
        assert worker.step("unwind", sleep=dict(token=token, deadline_ms=11)).token == token
        for operation in (
            dict(clock=dict(token=token)),
            dict(sleep=dict(token=token, deadline_ms=50)),
            dict(sleep=dict(token=token, deadline_ms=1)),
            dict(complete=dict(token=token, result=YES)),
        ):
            reject(worker, "CODE_STOPPED", **operation)
        reject(worker, "CODE_INACTIVE_TOKEN", unwound=dict(token=token + 1))
        worker.step("idle", *last(declared, ended(deadline_ms=11)), unwound=dict(token=token))

        again = start(worker, "ship", epoch=11)
        assert again > token
        reject(worker, "CODE_INACTIVE_TOKEN", sleep=dict(token=token, deadline_ms=11))
        worker.step("resume", declare=dict(token=again, **request))
        assert worker.step("resume", sleep=dict(token=again, deadline_ms=11)) == host.Resume(token=again)
        done = last(declared, ended(result=YES), epoch=11)
        worker.step("idle", *done, complete=dict(token=again, result=YES))


def test_a_timer_in_a_compute_suspends_its_caller(host, engines):
    _, (_, invoke), (_, lookup), (_, miss), *_ = traces()["nested call and repeat"]
    with session(host, engines) as worker:
        root = worker.step("run", frame=invoke).token
        worker.step("await_reply", lookup, call=dict(token=root, fn="price", args='["West"]'))
        child = worker.step("run", frame=miss).token
        assert worker.step("unwind", sleep=dict(token=child, deadline_ms=20)).token == child
        assert worker.step("unwind", unwound=dict(token=child)).token == root
        # Only the compute waits for the time. Its caller waits for the compute.
        facts = [ended(deadline_ms=20), ended(suspended=True)]
        worker.step("idle", *last(*facts, first=2), unwound=dict(token=root))


# Decisions


def test_a_decision_reads_and_decides(host, engines):
    with session(host, engines) as worker:
        token = start(worker, "offer")
        read = dict(token=token, source="app.votes", key="k")
        fetch = pb.Fact(fetch=pb.Fetch(fn="offer", source="app.votes", key="k"))
        worker.step("await_reply", frame(10, batch=pb.Batch(first=1, facts=[fetch])), read=read)
        reject(worker, "CODE_UNEXPECTED_INPUT", decide=dict(token=token, result=YES))
        vote = '{"outcome": "yes"}'
        reply = frame(10, values=pb.Values(read_id=1, payload=vote))
        assert worker.step("resume", frame=reply) == host.Resume(token=token, value=vote)
        assert worker.step("resume", read=read).value == vote
        facts = [pb.Fact(reread=1), ended(final=pb.Final(result=YES))]
        worker.step("idle", *last(*facts, first=2), decide=dict(token=token, result=YES))
        # The decision is over, and so is its token in every later job.
        reject(worker, "CODE_UNEXPECTED_INPUT", decide=dict(token=token, result=YES))
        again = start(worker, "offer", epoch=12)
        reject(worker, "CODE_INACTIVE_TOKEN", decide=dict(token=token, result=YES))
        done = last(ended(final=pb.Final(result=NO)), epoch=12)
        worker.step("idle", *done, decide=dict(token=again, result=NO))


def test_a_blocked_decision_cleans_up(host, engines):
    """The rules of a decision that suspends are never evaluated."""
    with session(host, engines) as worker:
        token = start(worker, "award")
        fetch = pb.Fact(fetch=pb.Fetch(fn="award", source="app.votes", key="k"))
        read = dict(token=token, source="app.votes", key="k")
        worker.step("await_reply", frame(10, batch=pb.Batch(first=1, facts=[fetch])), read=read)
        blocked = frame(10, values=pb.Values(read_id=1, blocked=True))
        assert worker.step("unwind", frame=blocked).token == token
        reject(worker, "CODE_STOPPED", decide=dict(token=token, result=YES, otherwise=NO))
        worker.step("idle", *last(ended(suspended=True), first=2), unwound=dict(token=token))


@pytest.mark.parametrize("fn", ["offer", "award"])
def test_a_decision_has_no_clock(host, engines, fn):
    """A refused operation changes nothing, so the decision can still end."""
    with session(host, engines) as worker:
        token = start(worker, fn)
        reject(worker, clock=dict(token=token))
        for deadline in (1, 10, 99):
            reject(worker, sleep=dict(token=token, deadline_ms=deadline))
        reject(worker, complete=dict(token=token, result=YES))
        reject(worker, "CODE_UNEXPECTED_INPUT", unwound=dict(token=token))
        final = pb.Final(result=YES)
        if fn == "offer":
            worker.step("idle", *last(ended(final=final)), decide=dict(token=token, result=YES))
            return
        policy = worker.step("policy", decide=dict(token=token, result=YES, otherwise=NO))
        final.otherwise = NO
        final.rules.SetInParent()
        worker.step("idle", *last(ended(final=final)), policy_result=dict(token=policy.token, rules=b""))


def test_only_a_decision_decides(host, engines):
    _, (_, invoke), (_, lookup), (_, miss), *_ = traces()["nested call and repeat"]
    with session(host, engines) as worker:
        root = worker.step("run", frame=invoke).token
        reject(worker, decide=dict(token=root, result="8"))
        worker.step("await_reply", lookup, call=dict(token=root, fn="price", args='["West"]'))
        child = worker.step("run", frame=miss).token
        reject(worker, decide=dict(token=child, result="4"))
        assert worker.step("resume", complete=dict(token=child, result="4")).value == "4"
        facts = [ended(result="4"), ended(result="8")]
        worker.step("idle", *last(*facts, first=2), complete=dict(token=root, result="8"))


@pytest.mark.parametrize(
    ("fn", "proposal"),
    [
        ("offer", {}),
        ("settle", {}),
        ("offer", review()),
        ("offer", review(release={})),
        ("offer", review(release={"no": NO, "expired": '"late"', "held": NO}, timeout_ms=1)),
        ("offer", review(release={"expired": NO}, timeout_ms=MAX_NUMBER)),
        ("offer", review(release={"expired": NO})),
        ("award", {"otherwise": NO}),
        ("award", {"otherwise": NO, "deadline_ms": 99}),
        # A time in the past is still a time. The wire has only positive ones.
        ("award", {"otherwise": NO, "deadline_ms": 5}),
        ("award", {"otherwise": NO, "deadline_ms": 0}),
        ("award", {"otherwise": NO, "deadline_ms": -7}),
        ("award", {"otherwise": NO, "deadline_ms": 99, **review()}),
    ],
)
def test_proposals(host, engines, fn, proposal):
    result = '["yes"]' if fn == "settle" else YES
    final = pb.Final(result=result, **proposal)
    if final.HasField("deadline_ms"):
        final.deadline_ms = max(final.deadline_ms, 1)
    if fn == "award":
        final.rules.SetInParent()
    done = last(ended(final=final))
    assert oracle(fn, final) == done[0].batch
    with session(host, engines) as worker:
        token = start(worker, fn, args='{"items": [{"id": "a"}]}' if fn == "settle" else ROW)
        decide = dict(token=token, result=result, **proposal)
        if fn == "award":
            policy = worker.step("policy", decide=decide)
            worker.step("idle", *done, policy_result=dict(token=policy.token, rules=b""))
        else:
            worker.step("idle", *done, decide=decide)


@pytest.mark.parametrize(
    ("fn", "proposal"),
    [
        ("offer", {"otherwise": NO}),
        ("offer", {"deadline_ms": 99}),
        ("award", {}),
        ("award", {"deadline_ms": 99}),
        ("award", {"otherwise": NO, **review(accept="")}),
        ("offer", review(source="app.orders")),
        ("offer", review(source="app.missing")),
        ("offer", review(source="app.rates")),
        ("offer", review(accept=" ")),
        ("offer", review(accept="no")),
        ("offer", review(release={" ": NO})),
        ("offer", review(timeout_ms=5)),
        ("offer", review(release={"expired": NO}, timeout_ms=0)),
        ("offer", review(release={"expired": NO}, timeout_ms=-1)),
        ("offer", review(release={"expired": NO}, timeout_ms=MAX_NUMBER + 1)),
        ("settle", review()),
    ],
)
def test_invalid_proposals(host, engines, fn, proposal):
    """The proposal is checked before its policy runs. The callback can still return another one."""
    result = '["yes"]' if fn == "settle" else YES
    with pytest.raises(ProtocolError):
        oracle(fn, pb.Final(result=result, **proposal))
    with session(host, engines) as worker:
        token = start(worker, fn, args='{"items":[{"id":"a"}]}' if fn == "settle" else ROW)
        reject(worker, decide=dict(token=token, result=result, **proposal))
        if fn == "award":
            worker.step("policy", decide=dict(token=token, result=YES, otherwise=NO))
        else:
            worker.step("idle", *last(ended(final=pb.Final(result=result))), decide=dict(token=token, result=result))


# Policies


def test_a_policy_ends_the_decision(host, engines):
    """The callback has returned, so only the policy has control. Its rules settle the job."""
    balance = rules.Balance(name="trucks", key="all")
    terms = [rules.Term(times=1, used=balance), rules.Term(times=0, left=balance), rules.Term(times=2, used=balance)]
    logical = rules.Rules()
    check = logical.rules.add().check
    check.amount.CopyFrom(rules.Amount(constant=-5, terms=terms))
    check.on_failure = rules.Check.REFUSE
    logical.rules.add().take.CopyFrom(rules.Take(pool="trucks", key="all", units=rules.Amount(constant=2)))
    normal = rules.Rules.FromString(logical.SerializeToString())
    del normal.rules[0].check.amount.terms[1:]
    normal.rules[0].check.amount.terms[0].times = 3
    check_rules(normal, application())

    unknown = rules.Rules()
    unknown.rules.add().take.CopyFrom(rules.Take(pool="boats", key="all", units=rules.Amount(constant=1)))
    unset = rules.Rules(rules=[rules.Rule()])

    with session(host, engines) as worker:
        token = start(worker, "award")
        proposal: dict[str, Any] = dict(result=YES, otherwise=NO, deadline_ms=99)
        policy = worker.step("policy", decide=dict(token=token, **proposal))
        assert policy == host.RunPolicy(token=policy.token, name="award", payload=ROW, decision=True)
        data = logical.SerializeToString()
        # The callback has ended. A policy can only return its rules.
        reject(worker, "CODE_INACTIVE_TOKEN", policy_result=dict(token=token, rules=data))
        reject(worker, "CODE_INACTIVE_TOKEN", decide=dict(token=token, **proposal))
        reject(worker, "CODE_INACTIVE_TOKEN", unwound=dict(token=token))
        reject(worker, "CODE_UNEXPECTED_INPUT", clock=dict(token=policy.token))
        reject(worker, "CODE_UNEXPECTED_INPUT", sleep=dict(token=policy.token, deadline_ms=99))
        reject(worker, "CODE_UNEXPECTED_INPUT", decide=dict(token=policy.token, **proposal))
        for invalid in (b"\xff", unknown.SerializeToString(), unset.SerializeToString()):
            reject(worker, "CODE_INVALID_INPUT", policy_result=dict(token=policy.token, rules=invalid))
        final = pb.Final(rules=normal, **proposal)
        done = last(ended(final=final))
        assert oracle("award", final) == done[0].batch
        worker.step("idle", *done, policy_result=dict(token=policy.token, rules=data))

        # Neither token survives the job.
        reject(worker, "CODE_UNEXPECTED_INPUT", policy_result=dict(token=policy.token, rules=data))
        again = start(worker, "award", epoch=12)
        assert again > policy.token
        for stale in (token, policy.token):
            reject(worker, "CODE_INACTIVE_TOKEN", decide=dict(token=stale, **proposal))
        reject(worker, "CODE_INACTIVE_TOKEN", policy_result=dict(token=policy.token, rules=data))
        second = worker.step("policy", decide=dict(token=again, **proposal))
        reject(worker, "CODE_INACTIVE_TOKEN", policy_result=dict(token=policy.token, rules=data))
        done = last(ended(final=final), epoch=12)
        worker.step("idle", *done, policy_result=dict(token=second.token, rules=data))


@pytest.mark.parametrize("ruled", [False, True])
def test_cancellation_drops_the_decision(host, engines, ruled):
    """Cancel while the callback or its policy runs. A late answer gets the same end and sends nothing."""
    with session(host, engines) as worker:
        token = start(worker, "award")
        late: dict[str, Any] = dict(decide=dict(token=token, result=YES, otherwise=NO))
        if ruled:
            policy = worker.step("policy", **late)
            late = dict(policy_result=dict(token=policy.token, rules=b""))
        closed = worker.step("closed", abort=dict(reason="REASON_CANCELLED"))
        assert closed.code == host.Closed.CODE_CANCELLED
        assert worker.step("closed", **late) == closed
