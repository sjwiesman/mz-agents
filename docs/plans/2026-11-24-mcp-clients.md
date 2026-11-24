# Sketch: durably recording MCP clients

Status: sketch, revision 2, after four adversarial reviews (engine semantics, MCP spec, security, operability). Not a plan of record. 2026-11-24.

Revision 1 proposed mapping MCP onto tools and actions with a thin `ctx.mcp.call` that chose between them. The reviews found that the mapping is right but almost every detail around it was wrong: the maintain path can't be reached from a step, model-chosen business keys crash or wedge cases, a read after a write returns the answer recorded before the write, a write that times out can be repeated, model-chosen arguments can send data anywhere the token can write, and the MCP protocol revision the sketch assumed is no longer current. [Review findings and dispositions](#appendix-review-findings-and-dispositions) records each finding and what changed.

## The question

A workflow that acts as an MCP client, typically an agent loop whose model calls tools on one or more MCP servers, should keep the engine's guarantees: a re-run asks nobody twice, a write goes out at most once through the gate, and every exchange is a row you can query, within retention. What does that take?

## Short answer

The engine needs no new concept. Every MCP exchange is a **tool answer** (a read, memoized in `requests`/`results`) or an **effect** (a write, admitted by the gate). The runtime keeps calling `/tool` and `/act` and never speaks MCP.

What revision 1 underestimated is that MCP adds a **second, untrusted decision-maker**. The model chooses which tool to call and with which arguments, and the server chooses what the tool does and what text comes back. So the design is mostly about three things:

1. **Who chooses each part of a call.** Identity, business keys and scoping arguments come from the case, never from the model.
2. **What a durable record means when the inputs are hostile.** Answers are replayed forever and are part of later memo keys.
3. **What "at most once" means over a protocol with no idempotency and best-effort cancellation.**

## Fit

The engine's pass costs, as measured on the emulator (comparisons/COMPARISON.md; paper §costs):

- Each awaited answer is at least one engine pass, about 0.3–0.5 s.
- Inline answering covers at most 4 new calls and 30 s per invocation.
- A write is 2–3 passes plus its settle window.

**A typical task.** 25 reads, 5 writes and about 31 model turns come to about 70 passes, or about 30 s of engine overhead. That sits on top of about 250 s of model time.

**Storage.** A loop inside a step can't use `ctx.loop` (loops.md), so each pass replays every earlier turn. Each run also records every value it read (`intents.val`). So bytes per case grow as turns² × result size.

**When it fits.** Use MCP from mz-agents when the agent's **writes need the gate or a person**, or when the loop is **one step inside a long case**. For chat, or a read-only research agent, run a plain agent loop outside the engine. This matches [the agent-loop pattern](../guide/patterns/agent-loop.md#is-this-a-good-fit).

## Wrapping a URL

The common case needs one line:

```python
from mz_agents import mcp

github = mcp.wrap("https://api.githubcopilot.com/mcp/")

endpoint = Endpoint([triage_wf], mcp=[github], ...)
```

and, in a step, one call:

```python
@wf.step
async def investigate(ctx: Ctx, issue: IssueRef) -> Finding:
    return await ctx.mcp.agent(github, task=f"Triage {issue.url}", bind=issue,
                               model=claude_turn, output=Finding)
```

Nothing else is declared. Every decision the explicit form below asks for has a default. The defaults come from the server, are pinned on first use, and are reviewed as a diff afterwards rather than written by hand first.

### What `wrap` infers

| Decision | Default | Where it comes from |
|---|---|---|
| Name | `github` | the URL host, minus `api.`/`mcp.` and the TLD; the `name=` argument overrides it |
| Tools | every tool the server lists | `tools/list` |
| Read or write | read if the tool says `readOnlyHint: true`, otherwise write | annotations, **pinned in the lockfile** |
| Write policy | `"approve"`: every write waits for a person in queue `mcp.<name>` | `writes="commit"` or `writes="refuse"` override it for the whole server |
| `bind` | a tool argument whose name matches a field of the `bind=` object passed at the call (`owner`, `repo`, `customer_id`) is bound and hidden from the model | the field names of the binding object |
| Write key | (scope, `tool_use_id`) | always, as in [Writes](#writes) |
| Read expiry | 1 day for open-world tools (`openWorldHint` absent or true), none otherwise | annotations |
| Auth | see below | the server's 401 response |
| Caps, concurrency, retry | 32 KiB results, 8 in flight, 3 attempts with `Retry-After` | built in |

### The lockfile writes itself

The lockfile from [The catalog and the lockfile](#the-catalog-and-the-lockfile) stays. Nobody runs `mz-agents mcp lock` by hand:

- **In `mz-agents dev`**, a wrapped server with no lock is listed once, and its lock is written to `mcp/<name>.lock.json` before the endpoint builds its manifest. The command prints a summary such as "github: 41 tools, 17 read, 24 write (approve), 3 bound args", plus the lock path, to commit with the code.
- **In `mz-agents run` and in deploys**, a missing lock is an error. The manifest is still built offline from the lock, so replicas agree and startup never depends on the server.
- **When the live server drifts from the lock**, the drifted tools are withheld and an operator notice is recorded. `mz-agents mcp lock --update` shows the diff (new tools, changed descriptions, flipped annotations) and accepts it. That makes it a `code_version` change like any other.

Trust-on-first-use is the price of being automatic. It moves the review from "declare 41 tools" to "read the diff when the server changes". The first listing is trusted as written, so wrap only servers you would give the token to anyway.

### Auth without configuration

`wrap` tries the call without credentials. On a 401 it reads the server's protected-resource metadata, then does the following:

- **An env var named `MCP_<NAME>_TOKEN` exists:** it is sent as a bearer token. The principal recorded in memo keys is a hash of the token's subject if the server exposes one, else the env var name.
- **The authorization server supports client credentials and `MCP_<NAME>_CLIENT_ID`/`_SECRET` exist:** the client-credentials flow runs, and the issuer is pinned in the lock.
- **Neither:** `mz-agents dev` stops with the exact variable names to set.

Discovery follows https URLs only. It refuses private and link-local addresses, and it never sends credentials to an origin other than the server's or its pinned issuer. This addresses the SSRF finding without forbidding discovery.

### What stays manual, and why

Being automatic is safe only where a wrong guess is cheap. Two guesses are not:

- **A server that lies with `readOnlyHint: true`** gets an ungated write. The lock pins the claim, so a server can't flip a tool to read-only later without a reviewed diff, but the first claim is trusted. `reads=`/`writes=` overrides are there for servers you don't trust that far.
- **Writes are never auto-committed.** `"approve"` is the default because the model picks write arguments after reading untrusted text. `writes="commit"` is one flag, and it means you accept that risk, in practice only when every write's targeting arguments are bound.

### `ctx.mcp.agent`

`ctx.mcp.agent(server, *servers, task=, bind=, model=, output=, max_turns=12)` is the loop under [Using it from a body](#using-it-from-a-body), packaged:

- It lists each server's catalog at body level.
- It calls `model`, a `@tool` that takes `(history, tool_specs)` and returns a turn.
- It routes `tool_use` blocks through `catalog.run`.
- It stops when the model returns an `output`-shaped answer, or at `max_turns` with `McpAgentGaveUp`.

Several servers are merged into one catalog with server-prefixed names. It must run in a step, and it raises `UsageError` at body level. A step makes the answer a decision that seals.

## Wrapping a client

`wrap` also takes an MCP client the application already has, in place of a URL. This covers stdio servers, in-process servers, custom auth, and agent code that already calls `session.call_tool`:

```python
from mcp import ClientSession
from mcp.client.stdio import stdio_client, StdioServerParameters

@contextlib.asynccontextmanager
async def linear_session():
    async with stdio_client(StdioServerParameters(command="linear-mcp")) as (r, w):
        async with ClientSession(r, w) as s:
            await s.initialize()
            yield s

linear = mcp.wrap(linear_session, name="linear", principal="svc-linear")
```

### What `wrap` accepts

| Accepts | Example | Notes |
|---|---|---|
| a zero-argument factory returning an async context manager that yields a session | the example above | **Preferred.** The endpoint opens a session per (server, principal) and reopens it after a restart or a dropped connection. |
| a reusable client object | FastMCP `Client(...)`, entered with `async with` per use | Treated as a factory. |
| an open `ClientSession` | `mcp.wrap(session, name=...)` | Allowed in `dev` and tests only. An open session can't be reopened, so it dies with the process. |

`wrap` needs only `list_tools()` and `call_tool(name, arguments)` from the session. Anything with those two methods works, including a test double.

### What a client takes away, and what `wrap` does instead

With a URL, the SDK owns the transport. With a client, the application owns it, so several defaults change:

| With a URL | With a client |
|---|---|
| Name from the host | `name=` required, or the server's self-reported `serverInfo.name`. The name only labels declarations and the lockfile, so self-reporting is harmless. |
| Principal from the token | `principal=` required. The SDK can't see the client's credentials. Leaving it out is an error, not a default, because a shared default label reintroduces the cross-principal reuse finding. |
| Auth discovered from a 401 | the client's own auth. `wrap` doesn't touch it. |
| **Write failures classified by transport stage** (connect refused is safe to retry, a timeout after send is in doubt) | **Exceptions classified by type.** `httpx.ConnectError` and `ConnectionRefusedError` are retried. `McpError` is classified by its JSON-RPC code. **Anything else from a write is unknown.** The SDK can't tell whether an arbitrary exception came before or after the server got the call, so it assumes after. A `classify=` hook lets the application name its own safe exceptions. |
| Byte cap enforced while streaming | cap enforced after the client returns. A hostile server can still exhaust endpoint memory inside the client, so a client wraps only servers you trust not to do that. |
| Server-to-client requests rejected by the SDK | `wrap` checks the session for sampling, elicitation and roots callbacks and refuses a session that has any. A callback runs mid-call inside the endpoint, where nothing is recorded. |
| stdio refused | **allowed**, because the application chose to spawn it. `wrap` warns once per replica if the server isn't marked `stateless=True`. A stdio server answers from the replica's disk, and two replicas can record different answers. |

Every other part stays the same:

- the lockfile, written by `dev` from the client's `list_tools()`
- read or write inference from annotations
- `bind`
- the write policy
- keys, caps and expiry
- `ctx.mcp.agent`

### Drop-in: keep calling `call_tool`

Existing agent code that holds a session and calls `call_tool` can keep doing so. `ctx.mcp.session(server)` returns an object with the client's own interface. Every call through it is recorded:

```python
@wf.step
async def investigate(ctx: Ctx, issue: IssueRef) -> Finding:
    session = ctx.mcp.session(linear, bind=issue)
    return await existing_agent_loop(session, issue)    # unchanged code: session.list_tools(), session.call_tool(...)
```

- **`list_tools()`** returns the catalog that was listed at body level and filtered by the lock.
- **`call_tool(name, args)`** goes through the same path as `catalog.run`:
  - a read is a memoized tool answer;
  - a write is gated under the server's write policy;
  - a refusal, invalid arguments or a changed tool comes back as a `CallToolResult` with `isError: true`, which agent code already handles.
- **Key without `tool_use_id`.** Drop-in code doesn't pass a `tool_use_id`, so the key uses the **call ordinal within the step**: the *n*th call through this session. The ordinal is deterministic under replay because everything before it is memoized. `asyncio.gather` and `ctx.all` assign ordinals in argument order. The ordinal also makes a read after a write a new question, as `tool_use_id` does.
- **What drop-in costs.** The model call inside `existing_agent_loop` must also be durable, or every replay re-asks the model and the ordinals shift. So `existing_agent_loop` has to call its model through a `@tool` (`ctx.tool(model_turn, ...)`), or through `ctx.mcp.model(anthropic_client)`, which wraps an Anthropic or OpenAI client the same way. A loop that calls the model SDK directly is refused at the first replay that sees a different `list_tools`/`call_tool` sequence: the step fails with `NondeterministicMcpCall` rather than recording answers under the wrong ordinals.

### Not covered: MCP inside the model call

Some model APIs call MCP servers themselves, for example the Anthropic API's MCP connector, where the API, not your code, runs `tools/call`. Those calls happen inside one model answer:

- They are recorded only as part of that answer, when the model `@tool` is memoized.
- They never pass the gate, so a write made that way can't be approved, budgeted or keyed.

`wrap` can't intercept them. `mz-agents mcp check` flags a model `@tool` that passes `mcp_servers` to the API, and the docs say: use server-side MCP for reads only, or wrap the server on your side instead.

The rest of this document is the explicit form that `wrap` expands into. Use it to override one tool, bind an argument whose name doesn't match, or classify a server you don't trust.

## Shape of the API (explicit)

```python
from mz_agents import mcp

github = mcp.server(
    "github",
    url="https://api.githubcopilot.com/mcp/",           # Streamable HTTP only in v1
    auth=mcp.Bearer(env="GITHUB_TOKEN", principal="svc-triage"),
    lock="mcp/github.lock.json",                        # pinned tool definitions, see below
    reads={
        "get_issue":   mcp.Read(bind={"owner": "owner", "repo": "repo"}),
        "list_issues": mcp.Read(bind={"owner": "owner", "repo": "repo"}),
    },
    writes={
        "create_issue": mcp.Write(bind={"owner": "owner", "repo": "repo"},
                                  approval=mcp.Approve(queue="triage")),
        "add_labels":   mcp.Write(bind={"owner": "owner", "repo": "repo"},
                                  budget=Budget(per_case=10)),
    },
    max_result_bytes=32 * 1024,
    max_concurrency=8,
)

endpoint = Endpoint([triage_wf], mcp=[github], ...)
```

- **`bind`** maps a tool argument to a field of the case's binding object. A bound argument is removed from the schema the model sees and filled in by the SDK. The model can never choose `owner` or `repo`.
- **Only listed tools exist.** No `unlisted=` option: a tool in neither `reads` nor `writes` is hidden from the model, and if the model names it anyway, the call is refused.
- **There are no maintain, `Undo` or `key_arg` options in v1** (see [Writes](#writes)).

### Expansion is offline

`mcp.server(...)` expands into ordinary declarations **from the declaration and the lockfile alone**. It never touches the network. This keeps the manifest a pure function of `code_version`. `Endpoint.__init__` is synchronous, the runtime loads one manifest per endpoint, and two replicas must publish the same one.

| MCP thing | Becomes | Name |
|---|---|---|
| `tools/list` | a `@tool` | `mcp.github.tools-list` |
| each tool in `reads` | its own `@tool` | `mcp.github.read.get_issue` |
| each tool in `writes` | its own `@action`, `args_schema={}` | `mcp.github.write.create_issue` |

**One declaration per tool, not a generic `call` tool.** This settles revision 1's open question:

- The manifest then lists exactly what can be called, and `/tool` can't be used to run a write as an ungated read.
- `retry` is per `ToolDecl`, so per-tool retry needs per-tool declarations.
- `mz-agents why` names the MCP tool.

MCP tool names allow `.` and `-` and are unique only per server. The SDK escapes them and rejects a name containing `/`.

### Using it from a body

```python
@wf.run
async def triage(ctx: Ctx, issue: IssueRef) -> Finding:
    catalog = await ctx.mcp.catalog(github, bind=issue)    # body level: memoized for the life of the case
    return await ctx.step(investigate, issue, catalog)


@wf.step
async def investigate(ctx: Ctx, issue: IssueRef, catalog: mcp.Catalog) -> Finding:
    history = [user_msg(issue)]
    for _ in range(MAX_TURNS):
        turn = await ctx.tool(agent_turn, history, catalog.tool_specs())
        if turn.final is not None:
            return turn.final
        results = await catalog.run(ctx, turn.tool_uses, on_write="approve")
        history = [*history, turn.as_message(), *results.as_messages()]
    return FALLBACK
```

- **`ctx.mcp.catalog` runs at body level.** A tool call's fingerprint is scoped to workflow, case and step or iteration (`protocol/identity.py:25`). Listing inside the step would list again for every step instance. At body level, the answer is kept for the life of the case and passed in.
- **`catalog.tool_specs()`** returns a neutral `ToolSpec` list, sorted by name and canonically encoded. It is part of the next model turn's memo key, so it must be stable. Adapters render it for the Anthropic or OpenAI formats.
- **`catalog.run(ctx, tool_uses, on_write=...)`** handles every `tool_use` block of a model turn through one `ctx.all`, so independent reads cost one pass rather than *k*. It returns exactly one result per `tool_use`, which the Messages API requires.
- **`on_write` makes the write policy explicit** at the loop, because the model, not the call site, picks the tool. The values are `"refuse"` (the default), `"approve"` and `"commit"`. An `mcp.Write(approval=...)` always asks, whatever `on_write` says.
- **Every outcome becomes a model-visible result** of one type that records how it was produced: `read`, `refused`, `invalid_args`, `write_confirmed`, `write_failed`, `write_unknown`, `write_declined`, `superseded` or `tool_changed`. Nothing an MCP call does raises into the step, except an infrastructure error (see [Errors](#errors)).

## Reads

### Memo key

The fingerprint already includes the workflow, case and scope (`identity.py:25`). The request adds:

| Field | Why |
|---|---|
| tool name, arguments (after `bind`) | the question |
| **`tool_use_id`** of the model block that asked | so a read that repeats after a write is a new question, not the old answer (**review blocker**). Replay is unaffected: the id is part of the recorded model turn. |
| **definition hash** from the catalog | so a changed tool definition asks again |
| **principal** (non-secret) | so a rotated or different credential does not reuse answers fetched under another identity |

Two calls from the same model block share one answer. Repeats across turns do not.

### Answers

The endpoint parses and caps the result before it records anything:

- **Size cap.** The byte cap is enforced while streaming: an over-cap stream is aborted, not parsed and then truncated. The default is 32 KiB, so that results fit a model context and the turns² growth stays bounded.
- **Over-cap results** record a truncated text block and a note. No hash is stored that nobody can resolve.
- **`structuredContent`** is validated against the pinned `outputSchema`. A mismatch is an error answer.
- **`resource_link`s** are recorded as links and never fetched.
- **Content blocks** with `audience: ["user"]` are left out of the model result.
- **Untrusted framing.** `as_messages()` frames every result as untrusted data (the delimiter pattern of tools.md's `classify_prompt`).

### Expiry

Answers that carry text from other people (issue bodies, file contents) default to `expire_after=` of a day. A poisoned answer then does not live for the life of the case. A tool of a frozen dataset can opt out. `isError` answers default to an expiry of 5 minutes.

## Writes

A write is a commit, issued from a step, and decided once. There is no maintain path in v1:

- **Maintain can't be used here.** The loop is in a step, and `ctx.maintain` inside a step raises `UsageError` (`sdk/ctx.py:642`). A model's write is a decision, which is what commit is for (maintain-or-commit.md).
- **MCP has no undo.** A hand-mapped undo (for example `remove_labels` for `add_labels`) also removes labels that were already there, and it adds the same args as the default anyway.

### Identity and business key

A commit's ID is a hash of the action, business key, workflow and case, **not of the args** (`identity.py:93`). Committing one key twice in one run with different args raises `UsageError` (`ctx.py:708`). So a business key the model chooses, such as `("owner", "repo", "title")`:

- crashes the run deterministically on every replay when the model retries the same title with a new body, and
- puts two cases that pick the same title in a `hold` conflict.

v1 therefore keys every MCP write on reserved fields that the SDK adds and `/act` strips before sending: **(step scope, `tool_use_id`)**. That means one effect per model request. Replay is deterministic because the model turn is memoized. A developer can add bound arguments to the key (`mcp.Write(key=("owner", "repo"))`) to get cross-case exclusivity, but never arguments the model chooses.

### Gate options pass through

`settle`, `budget`, `on_conflict`, `retry`, `permanent`, `hold_while` and `approval` all pass through.

- **`approval=`** expands to `ctx.approval(...)` before the commit, with `material` set to (tool, all args, definition hash).
- **Writes without `bind` default to requiring approval.** That is the main brake on prompt-injected exfiltration.

### Outcomes

| What happened | Effect state | What the model sees |
|---|---|---|
| result, `isError` false | confirmed | the result |
| result, `isError` true | **failed**: the body raises `PermanentError` | the result, marked failed. A new attempt is a new `tool_use`, so a new effect. |
| connect refused, DNS failure, 5xx before the request was accepted | retried under `retry` | nothing until it settles |
| **timeout, stream lost after send, reset mid-response** | **unknown**: never retried | "outcome unknown; do not assume it happened or didn't" |
| JSON-RPC `-32602` / unknown tool | failed | `tool_changed` |
| approval declined | not issued | `write_declined` |
| budget exhausted | waits for the budget | nothing until it settles |

The **unknown** row is the main change from revision 1, which retried transport errors.

- MCP has no idempotency key.
- The spec says a disconnection should not be read as cancellation, so the server may finish the call.
- `notifications/cancelled` is best-effort.

So any write whose request may have reached the server is in doubt. It goes to the existing unknown-effect runbook: an operator, or a reconcile read the developer declares (`mcp.Write(reconcile=lambda args, catalog: ("get_issue", {...}))`). It is never re-sent automatically. A write declares `Idempotent` only with an argument the developer has verified the server deduplicates on. It is never inferred from `_meta` or `idempotentHint`.

`EffectTimeoutError` from the await is reported to the model as "still pending". The commit is still declared on replay and may still go out, so telling the model it failed would be a lie.

## The catalog and the lockfile

Tool descriptions are prompt text written by the server. Revision 1 said a description change "does not invalidate". Every reviewer flagged that as the tool-poisoning (rug-pull) vector.

- **`mz-agents mcp lock`** writes a lockfile. For each declared tool it pins a canonical (JCS) hash of the name, description, `inputSchema`, `outputSchema` and annotations, plus the server's self-reported version. The lockfile is part of the code, so changing it is a `code_version` change.
- **The model sees only pinned definitions**, or developer overrides of the descriptions. It never sees live ones.
- **`ctx.mcp.catalog`** lists live and compares each declared tool with the lock:
  - A match: the tool is offered.
  - A mismatch or a missing tool: the tool is withheld and an operator notice is recorded. A drifted tool that the model calls anyway (from an older recorded turn) gets `tool_changed`.
  - It never fails the case.
- **Behaviour changes under an unchanged definition can't be detected.** A server in `reads` must be trusted not to write. Use read-only scopes for read-only servers, and put such servers on a separate token from servers with writes.
- **Annotations** (`readOnlyHint`, `destructiveHint`, `idempotentHint`) are untrusted hints. They are recorded in the lock and compared at `mz-agents mcp check`, in both directions, as warnings. Absent annotations default to `readOnlyHint: false`, so the check flags only explicit contradictions. They never decide anything.
- **No catalog `expire_after`.**
  - Before the step seals, a refreshed catalog changes the next model turn's key. The model is then asked again after writes were already sent.
  - After the seal, nothing awaits the catalog, so nothing refreshes it.
  - Refresh by re-locking and rolling out. In-flight cases keep their recorded catalog.

## Errors

| Error | Handling |
|---|---|
| connect error, 5xx, 429 on a read | retried. 429 honours `Retry-After` (a new `RetryAfterError` the runtime schedules). Per-server `max_concurrency` limits fan-out. |
| `isError` that is really transient (a server that wraps upstream 429s) | a per-server `is_transient(result)` hook turns it into a retry instead of a recorded answer |
| 401 | refresh once if the provider can, then `PermanentError`. The case fails visibly and retries on `error_retry`. **Never shown to the model.** |
| 403 `insufficient_scope` | `PermanentError`. A configuration problem. |
| `-32602` / unknown tool / method not found on a call | recorded `isError`, shown to the model as `tool_changed` |
| `-32021` missing client capability, `-32022` unsupported protocol version | `PermanentError`. A configuration problem. |
| invalid args (fails the pinned `inputSchema`, wrong key fields) | caught in `catalog.run` **before** `ctx.tool`/`ctx.commit` and returned as `invalid_args`. Revision 1 let these raise `UsageError` and fail the run. |

`error` text recorded in `results.error` is scrubbed to class, code and a truncated message, with no URLs or headers.

## Protocol revisions and transports

According to the spec review, the current MCP revision is **2026-07-28**. It changes several things revision 1 relied on:

- There is no `initialize`, protocol session or `Mcp-Session-Id`.
- Protocol version and client capabilities travel in each request's `_meta`.
- `server/discover` is added.
- Server-initiated requests are replaced by **Multi Round-Trip Requests** (`resultType: "input_required"` + `requestState`).
- Tasks move to an extension.
- Sampling and roots are deprecated.

Servers will speak 2025-11-25 for some time, so the endpoint uses the `mcp` 2.x SDK, which supports both. Each recorded answer stores the negotiated protocol version and self-reported `serverInfo`, **for audit only and never as a memo key**.

> These protocol claims come from the spec reviewer's reading of modelcontextprotocol.io/specification/2026-07-28 and its changelog. Check them against the spec before implementing.

**v1 transports.** v1 supports Streamable HTTP only, including the 2025-11-25 rule "404 on a session id → initialize again". stdio is refused:

- An endpoint is stateless and replicated, so a stdio subprocess per replica answers from that replica's disk.
- The spec still recommends that clients support stdio, so a later version can allow it for servers declared `stateless=True`.

**Stateful tools.** Under 2026-07-28, server state travels as explicit handles inside results. That makes it invisible to the protocol, so a `stateful=True` flag can't be checked. A recorded handle (a cart id, a browser context) may have expired by the time a resumed loop uses it live, and the server then returns an `isError` that the model has to handle. Reads that return handles should set a short `expire_after`.

## Security model

**Assets:**

- the credentials
- the data behind them
- recorded answers and model histories
- reviewers' attention
- endpoint resources

**Adversaries:**

- anyone who can write text a read returns (issue bodies, file contents)
- a malicious or compromised server
- a customer steering their own case
- an insider with SQL read access

| Threat | Mitigation in this revision |
|---|---|
| Injected text makes the model write data somewhere the token can reach | `bind` scoping arguments to the case; approval by default for unbound writes; per-case budgets; one token per trust zone |
| Poisoned answer replayed on every re-run | default `expire_after` on user-authored content; untrusted framing; `mz-agents forget` (below) |
| Rug pull or tool poisoning | the lockfile; pinned descriptions only; drift withholds the tool |
| Running a write through `/tool` | one declaration per tool. `/tool` rejects names outside `reads`. A test asserts the manifest has no path from `/tool` to a write. |
| Answers reused across principals or credential rotations | principal in the read key; connection pool keyed on (server, principal) |
| A row key reused for another tenant replaying tenant A's answers into tenant B's stay | answers are shared across stays of a row (`case_id` is the row key). A `share_across_stays=False` option adds the stay to the key. The docs say: don't key a cases view on a reusable identifier. |
| Resource exhaustion (huge results, endless cursors, schema bombs, 100k tools) | streaming byte cap; caps on page count, tool count, schema depth and size, and description length; `$ref` not resolved when hashing; hard per-call timeout |
| SSRF through `resource_link` or OAuth discovery | links never followed; no cross-origin redirects; `auth` sent only to the declared origin; private and link-local ranges blocked; no dynamic OAuth discovery in v1 |
| Secrets in recorded args and results | **no `redact=`.** Revision 1's version both breaks calls (the runtime sends the stored args, `caller.py:120`) and leaks through the model turn's history. Args carry secret *references* the endpoint resolves at send time. `authorize=` forbids reading secret-bearing paths. A result secret scanner runs before recording. |
| SQL readers seeing every tenant's MCP traffic | `mcp_calls` lives in its own schema, with no default grants and an operator role. Hashes rather than args for analysts. |
| Server-initiated requests (sampling, elicitation) | the endpoint rejects every server-to-client request whatever it advertised, until MRTR support exists |

**`authorize=lambda case, args: bool`** on `Read` and `Write` is the general form of `bind`, the same idea as the agent-loop pattern's `row.customer_id == customer_id` check. A refusal is a `refused` result shown to the model.

**`mz-agents forget --tool ... --where ...`** writes a newer, expired `results` row for the matching fingerprints, so a replay asks again. It is also the erasure path within retention.

## Auth

`auth=` is a provider interface, not a token:

- **`Bearer(env=, principal=)`** for servers that accept a static token. The principal is a required non-secret label that goes into memo keys.
- **`ClientCredentials(issuer=, client_id=, secret_ref= | private_key_jwt=)`** for the OAuth client-credentials extension. It refreshes before expiry, sends the RFC 8707 `resource` parameter, and pins the issuer.
- **Deferred: `Delegated(principal=lambda case: ...)`**, acting for a person through stored per-principal refresh tokens. It needs consent UX and a token store, and it is the reason the principal is in memo keys from day one.

Several replicas refreshing one rotating refresh token race each other. v1 supports only client credentials or static tokens.

## What a query sees

The view goes in a separate schema (`<engine>_mcp`) with no default grants:

```sql
CREATE VIEW mcp_calls AS
SELECT r.workflow,
       r.request ->> 'case'                    AS case_id,
       r.request ->> 'scope'                   AS scope,
       r.request ->> 'tool'                    AS decl,           -- mcp.github.read.get_issue
       r.request -> 'args' -> 'tool_use_id'    AS tool_use_id,
       COALESCE((res.result ->> 'isError')::bool, false) AS is_error,
       res.error                               AS error,
       r.at AS asked_at, res.at AS answered_at
FROM requests r
LEFT JOIN latest_results res USING (fingerprint)
WHERE r.kind = 'tool' AND r.request ->> 'tool' LIKE 'mcp.%';
```

- **Fixes from revision 1.** It joins `latest_results` rather than raw `results`, which duplicated rows after refreshes and error retries. It includes `error`, which is the only field set on error answers. It has the right server prefix and the scope.
- **What it leaves out.** Arguments and results stay out of the default view. An operator-only variant includes them.
- **Writes** union in from the effects views (`action LIKE 'mcp.%'`).
- **Cost.** `mcp_cost_by_case` sums the model tool's `usage`. The model `@tool` must return it.
- **Retention.** Retention and archiving delete `requests`/`results` 7 days after a case ends (`maintenance.sql`). Export before then for audit.

## Testing

- **`mcp.testing.FakeServer(github, {"get_issue": fn, ...})`** produces the `answers=` for `run_step` and the scripting for `Simulation`. It generates catalog answers whose definition hashes match the lock.
- **A cassette recorder** in `mz-agents dev` saves real exchanges under the same fingerprint inputs, for replay in tests.
- **`mz-agents mcp check ENDPOINT`** for CI. It compares the live server with the lockfile, compares annotations with the classification, and flags a tool that moved between `reads` and `writes`.

## Rollout

A tool moved between `reads` and `writes` runs again:

- Read to write: it already ran as a read, and the commit runs it again.
- Write to read: it runs ungated.

So reclassification must be a `rollout plan` warning. A write removed from `writes` stays as a **tombstone action** until its effects are final, because views are generated from manifests.

Changes to the lockfile, the refusal text or `tool_specs()` rendering change memo keys of in-flight model turns. They need a `code_version` bump. `rollout plan` can't predict an agent's writes once a replay diverges.

## Integrating the OpenAI Agents SDK

Temporal ships a GA integration with the OpenAI Agents SDK. It lives in `temporalio/ai-integrations` as `temporalio.openai_agents`, with durable MCP in `temporalio.mcp`. An agent written with `Agent`, `Runner.run`, `@function_tool` and `MCPServer*` runs inside a workflow nearly unchanged. Model calls become activities, and the agent loop becomes replayed workflow code. We can offer the same thing, and most of the pieces are the ones above. This section maps Temporal's design onto ours and marks where the two engines differ.

> Read from the source of `temporalio/ai-integrations` (2026-11-20) and `openai-agents-python` 0.26.0, not from the docs. Re-check before building.

### How Temporal does it

**One plugin.** `OpenAIAgentsPlugin(model_params=ModelActivityParameters(...), mcp_servers={...})` is passed to `Client.connect`.

**A custom runner.** The plugin installs `TemporalOpenAIRunner` through `agents.run.set_default_agent_runner`, an experimental hook. Outside a workflow it passes through. Inside one, it does three things:

- **Rejects what can't be made durable:**
  - `Model` objects instead of model names;
  - a per-run `model_provider`;
  - bare callables as tools;
  - `SQLiteSession`;
  - `LocalShellTool` and `ComputerTool`;
  - tracing API keys.
- **Swaps in `_TemporalModelProvider`.**
- **Runs sync `@function_tool`s inline,** since the workflow has no threads.

**A model stub.** `_TemporalModelStub.get_response(...)` serializes every argument into an `ActivityModelInput`: instructions, input, settings, tools reduced to schemas, handoffs, output schema and `previous_response_id`. It runs that input as one activity. The worker rebuilds the tools with no-op invokers, calls the real provider, and returns the `ModelResponse`. Only model calls are activities. Turns, tool dispatch, handoffs and guardrails run in the workflow and replay from history.

**Tools.**

- `activity_as_tool(fn, ...)` and `nexus_operation_as_tool(...)` build a `FunctionTool` whose `on_invoke_tool` runs a durable activity or Nexus operation.
- A plain `@function_tool` runs in the workflow. It must be deterministic, and it runs again on every replay.
- `needs_approval=True` works through `RunState` interruptions.

**MCP.** `temporal_mcp_server(name)` returns an `MCPServer` proxy whose `list_tools`, `call_tool` and prompt and resource methods are each one activity. `list_tools` is cached in workflow state. Stateful servers are pinned to the worker holding the session, through a per-run task queue. If that worker is lost, the run gets `DedicatedWorkerFailure`.

**Retries.** The OpenAI client runs with `max_retries=0`.

- 408, 409, 429 and 5xx are retryable, honoring `retry-after`.
- Other 4xx errors are non-retryable.

**The rest:**

- Sessions are `WorkflowSession`, workflow state.
- Tracing uses deterministic IDs, and spans are suppressed during replay.
- Streaming is experimental: events are published through workflow streams, and the workflow itself sees them only once the activity ends.
- Hosted tools such as `WebSearchTool` and `HostedMCPTool` are only as durable as the model activity they run in.

### The same shape on mz-agents

```python
from agents import Agent, Runner, function_tool
from mz_agents.openai_agents import OpenAIAgents, tool_as_tool, action_as_tool, mcp_server

oa = OpenAIAgents(provider=MultiProvider(), retry=Retry(max_attempts=5))   # endpoint side
endpoint = Endpoint([triage_wf], openai_agents=oa, mcp=[github], tools=[track], actions=[refund])

triager = Agent(
    name="triage",
    model="gpt-5.5",
    instructions="...",
    tools=[tool_as_tool(track), action_as_tool(refund, approval=mcp.Approve(queue="refunds"))],
    mcp_servers=[mcp_server(github)],
    output_type=Finding,
)

@wf.step
async def investigate(ctx: Ctx, ticket: Ticket) -> Finding:
    result = await Runner.run(triager, ticket.body)       # unchanged Agents SDK code
    return result.final_output
```

| Temporal | mz-agents | Note |
|---|---|---|
| `OpenAIAgentsPlugin` on the client and worker | `OpenAIAgents(...)` on the `Endpoint` | The endpoint is where the model runs. The runtime still never calls OpenAI. |
| `TemporalOpenAIRunner`, active when `workflow.in_workflow()` | `MzRunner`, active when a `Ctx` is current (a new contextvar the SDK sets around each invocation; none exists today) | The same rejections, plus `conversation_id`, explained below |
| model stub → activity | model stub → `ctx.tool(openai.model, ModelInput)` | The memo key is the serialized input, as with any model `@tool`. Changing the model name, instructions or tools asks again. |
| `ModelActivityParameters` (timeouts, retry, task queue) | `OpenAIAgents(retry=, timeout=, client=)` | Status mapping copied from Temporal. `AsyncOpenAI(max_retries=0)`. |
| `activity_as_tool(fn)` | `tool_as_tool(t)`: a read, memoized | Arguments go through the tool's own validation. Bad arguments go back to the model through the SDK's `failure_error_function`. |
| *(no equivalent; an activity tool is just an activity)* | `action_as_tool(a, approval=, bind=)`: a gated commit | Writes get everything in [Writes](#writes): keyed on (scope, `tool_use_id`), outcomes as tagged results, unknown never re-sent. Temporal leaves exactly-once side effects to the activity author. |
| `needs_approval=True` → `RunState` interruption → resume | `needs_approval=True` → `ctx.approval` inside the tool's invoker | The runner strips `needs_approval` before the SDK sees it, so the run never interrupts. The wait is an ordinary suspended run. No `RunState` serialization. |
| `temporal_mcp_server(name)` | `mcp_server(wrapped)`: an `agents.mcp.MCPServer` over a server from `mcp.wrap(...)` | Reads, writes, lockfile and `bind` as above. `list_tools` returns the case's recorded catalog. |
| stateful MCP pinned to a worker | refused | No worker affinity. See [stateful tools](#protocol-revisions-and-transports). |
| `WorkflowSession` | `CaseSession`: items held as `ctx.each` loop state | One iteration per user message, as in the agent-loop pattern |
| replay-safe trace provider | spans exported from the endpoint's model and tool calls, where the real call happens once. Body-side tracing off. | A body re-runs many times, so body spans would duplicate. |
| streaming via workflow streams | not in v1 | An answer is recorded whole |

### Where our engine differs from Temporal

A Temporal workflow suspends by awaiting a future, and the event loop just parks. An mz-agents run suspends by **raising** `Suspend`, a `BaseException`. The run ends, and the body runs again from the top once the answer is recorded. The Agents SDK was written for the first model. Three consequences follow.

**1. The SDK must let `Suspend` through.** `Suspend` subclasses `BaseException`, so it gets past the SDK's `except Exception` handlers and its default `failure_error_function`, which would otherwise turn it into a string for the model. Some SDK paths do catch `BaseException`. In 0.26.0, `_record_completed_function_tool_tasks` (`run_internal/tool_execution.py:350`) collects a tool task's exception and re-raises it after draining siblings, which is fine. Every such path must re-raise, and a test suite pinned to the SDK version must assert that a `Suspend` from the model stub, a tool, a guardrail and an MCP call each reaches the body. The integration pins a compatible SDK range, as Temporal's README does.

**2. Parallel tool calls lose their parallelism.** The SDK runs each function tool call as an `asyncio` task (`tool_execution.py:1681`). When one fails, it cancels the siblings that are still pending (`_drain_pending_tasks_for_sibling_category_failure`). The first tool to raise `Suspend` cancels the others before they record their requests, so *k* parallel reads cost *k* passes. The fix belongs in the model stub, not the tools:

- When `get_response` returns a `ModelResponse` with function calls, it first looks up every read among them with `ctx.all`, and raises `Suspend` only after all of them are recorded.
- By the time the SDK dispatches the tools, their answers exist and no tool suspends.
- Writes aren't prefetched. They wait at the gate, and approvals are per call.

Temporal doesn't need this, because its activities are scheduled before anything awaits.

**3. Each pass replays the whole run.** Temporal replays from an event history. Our body re-executes `Runner.run` from the top on every pass, re-serializing every earlier model input to compute its memo key. A run with *n* turns costs O(n²) serialization per pass, plus the storage growth in [Fit](#fit). Temporal pays the same payload size per model activity, but not the re-hashing. History by reference ([Later](#later)) fixes both.

### What `MzRunner` refuses

| Input | Reason |
|---|---|
| everything Temporal refuses | the same reasons |
| `conversation_id` (Responses API server-side conversations) | The conversation lives on OpenAI's side and advances on every call. A model answer recorded and then asked again after a lost response would append twice, and the memo key can't see the server's state. `previous_response_id` is allowed: it names a fixed response. |
| `HostedMCPTool` with `require_approval="never"` on a server that isn't read-only | Its calls happen inside the model answer and never pass the gate ([MCP inside the model call](#not-covered-mcp-inside-the-model-call)). Allowed for reads, with a warning. |
| a plain `@function_tool` that awaits I/O | It would run on every pass. Wrap it with `tool_as_tool` or `action_as_tool`. Detected only at runtime, by a guard that patches `socket` and `httpx` while a body runs, so this is a lint, not a guarantee. |
| `Runner.run` at body level | Use a step, so the agent's answer seals. Allowed with a warning for agents with no writes, whose answer may legitimately track the data. |
| `Runner.run_streamed` | not in v1 |

### Why this is worth doing

On Temporal, the integration makes OpenAI agents durable: crashes resume, and model calls aren't repeated. On mz-agents the integration also gets the two things Temporal leaves to the user:

- **Writes through the gate.** `action_as_tool` gives an agent's side effects business keys, settle windows, budgets, approvals and an unknown state that is never re-sent. On Temporal, an activity tool is at-least-once, and dedupe is the author's job.
- **Reaction to data.** An agent run in a step stays live until it returns. A chargeback that opens mid-run re-runs it, and any approval it was waiting on leaves the queue. On Temporal, that takes a signal handler the agent author writes.

The price is the pass cost in [Fit](#fit). It is the same trade the rest of this document makes.

## Integrating LangChain and LangGraph

LangChain v1 agents (`create_agent`) are LangGraph graphs, so this section covers both. Unlike the OpenAI Agents SDK, LangGraph is already partly durable: a checkpointer saves state after each superstep, `interrupt()` pauses a node, and `Command(resume=)` continues it. So the question is not only "how do we make it durable" but also "which engine owns state", and what ours adds.

> Read from source: langchain-core 1.8.4, langchain 1.5.2, langgraph 1.2.24, langchain-mcp-adapters, `temporalio-langgraph` 1.0.0, Restate's `ext/langchain` and `agents/langgraph`, and the pre-release `inngest_langchain`. I didn't run any of them. Line references are to those versions.

### How the others do it

| Engine | Seam | State | Interrupts | Parallel tool calls |
|---|---|---|---|---|
| **Temporal** (`temporalio-langgraph`, GA) | The Pregel loop runs in the workflow. A node with `metadata={"execute_in": "activity"}` has its function replaced by an activity call. | `InMemorySaver` only, rebuilt by replaying history. LangGraph `retry_policy`, `idle_timeout` and cache TTL are refused. | A `GraphInterrupt` raised in an activity is returned and re-raised in the workflow | concurrent, as activities |
| **Restate** | `RestateMiddleware`: `awrap_model_call` journals the model call. `awrap_tool_call` does not journal tool side effects; users wrap them. For graphs, a `SqlCheckpointSaver` in Restate's store, with `durability="sync"`. | Restate's store | durable signal waits keyed by interrupt id | made sequential by a turnstile in `tool_call_id` order |
| **Inngest** (pre-release, the closest analogue: its step interrupts are also `BaseException`s) | middleware: each model call is a step (`agent/model-<n>`), each tool call a step (`agent/tool-<tool_call_id>`) | **any checkpointer refused** | n/a | `max_concurrency=1`. The first interrupt is stored and re-raised before any later step starts. |
| **DBOS** | no library: a demo combines `PostgresSaver`, a tool that is also a DBOS workflow, and `DBOS.recv` for approval | Postgres checkpointer | `recv` | n/a |

**What none of them give you:**

- exactly-once side effects under a business key;
- approval bound to the exact effect it approved. A HITL `edit` decision changes the arguments, and nothing ties the approval to what then runs;
- reaction to changes in external data. A checkpoint is a snapshot.

That is the case for doing this on mz-agents.

### Shape

```python
from langchain.agents import create_agent
from mz_agents.langchain import MzMiddleware, tool_as_lc, action_as_lc

agent = create_agent(
    model="anthropic:claude-opus-5-5",
    tools=[tool_as_lc(track), action_as_lc(refund, approval=mcp.Approve(queue="refunds")),
           *github.as_langchain_tools()],               # github = mcp.wrap(url)
    middleware=[..., MzMiddleware()],                    # last = innermost
)

@wf.step
async def investigate(ctx: Ctx, ticket: Ticket) -> str:
    out = await agent.ainvoke({"messages": [("user", ticket.body)]})   # no checkpointer
    return out["messages"][-1].content
```

**`MzMiddleware`** is the whole integration for `create_agent`.

- **`awrap_model_call(request, handler)`** turns the request into a canonical document and runs `ctx.tool(langchain.model, doc)`. The real `handler` runs in the endpoint's model tool. The document holds the system message, the messages **with their ids removed**, tool schemas, `tool_choice`, `response_format` and model settings.
  - Message ids are random: callback run ids are `uuid7`, and `add_messages` assigns `uuid4` to any message without an id. Hashing them would miss the memo on every pass.
  - The recorded `AIMessage` is returned with its recorded id, so `tool_call_id`s are stable across passes.
- **Prefetch.** Before returning a response that holds tool calls, `awrap_model_call` looks up every *read* among them with `ctx.all`. This is the same prefetch as the OpenAI integration: LangGraph dispatches tool calls as separate `Send` tasks and cancels siblings when one raises (`pregel/_runner.py:626,665`). Without the prefetch, *k* parallel reads cost *k* passes. With it, no read tool suspends.
- **`awrap_tool_call(request, handler)`** dispatches on the tool's declaration:
  - a read is `ctx.tool`;
  - a write is the gated commit from [Writes](#writes), keyed on (scope, `tool_call_id`);
  - an undeclared tool is refused.
  - It returns a `ToolMessage` with a deterministic id derived from the case and the `tool_call_id`.
  - `tool_as_lc` and `action_as_lc` build `StructuredTool`s with a `coroutine` but no `func`, so nothing runs on an executor thread. Their metadata carries the declaration the middleware dispatches on.
- **It must be the last middleware in the list**, the innermost. `ModelRetryMiddleware`, fallbacks and summarization then sit outside it, and each retry attempt is its own memoized call. Outside middleware sees recorded answers like any other.

### Where `Suspend` must not be raised

Our runs suspend by raising `Suspend(BaseException)`. LangChain mostly catches `Exception`, so `Suspend` passes, with two exceptions that decide where the seams go.

- **Never from inside a chat model.** `BaseChatModel.agenerate` gathers with `return_exceptions=True`. On error it calls `on_llm_end` for every result that `not isinstance(res, Exception)`, and builds that list by reading `res.generations`. A `Suspend` is not an `Exception`, so it becomes an `AttributeError` (`language_models/chat_models.py:1897-1910`, checked). So the integration is middleware, not a wrapping `BaseChatModel`. A wrapping model also loses to `bind_tools`, which returns a binding around the *inner* model.
- **Never into a LangGraph node with an `error_handler`.** With more than one task in a superstep, a task's exception is committed as an `ERROR` write. If the node has an error handler, the exception is routed to it and swallowed, because only `GraphBubbleUp` is excluded (`pregel/_runner.py:505-512`, checked). The runner refuses graphs whose nodes declare error handlers. That includes `create_agent`'s, if a future version adds any.

Everywhere else, `Suspend` passes through:

- `BaseTool.arun`: fires `on_tool_error` and re-raises.
- `ToolNode`: `except GraphBubbleUp: raise` / `except Exception`.
- The retry layer: catches `Exception` only.
- The single-task fast path.

Suspends show up as tool and chain errors in callbacks. See [Tracing](#tracing-and-callbacks).

### Who owns state: no checkpointer

**The engine is the only source of truth, as with Inngest.**

- `MzRunner` refuses a graph compiled with a checkpointer, and runs the graph fresh on every pass.
- State is rebuilt by re-executing nodes against recorded answers, the same way our body re-runs from the top.
- A LangGraph checkpointer would be redundant, and would also be wrong here:
  - Checkpoint ids are `uuid6`, timestamps are wall-clock, and task ids hash the checkpoint id (`pregel/_checkpoint.py:45`, `_algo.py:551`). Nothing it saved is stable across our passes.
  - A suspend leaves an `ERROR` write carrying `repr(Suspend)` in the store.

**Cost.** A pass replays every superstep up to the one that is waiting. That is the same O(turns²) as our own loop in [Fit](#fit). LangGraph's own checkpointer avoids it by resuming from the last superstep. That is the main thing this integration gives up, and history by reference is the fix for it too.

### `interrupt()` and human-in-the-loop

`interrupt()` needs a checkpointer to store its resume value. Its ids derive from checkpoint namespaces, which aren't stable across our passes. So the runner doesn't let LangGraph handle it:

- **`mz_agents.langgraph.interrupt(value)`** is a drop-in for nodes. It calls `ctx.approval(name=f"{node}:{n}", show=value, material=value)`, where `n` counts interrupts within the node. On a later pass the recorded decision is returned.
  - This matches LangGraph's own semantics, in which the node re-runs from the top when resumed.
  - It adds what LangGraph lacks: if the node re-runs with a different `value`, the material changed and the reviewer is asked again.
- **A `GraphInterrupt` that reaches the runner** means some code called LangGraph's own `interrupt`. The runner fails the step with a `UsageError` that names the node, and does not return a half-finished graph as an answer.
- **`HumanInTheLoopMiddleware`** is replaced by `approval=` on `action_as_lc`, or `MzMiddleware(approve={"tool_name": ...})`.
  - An *edit* decision returns new arguments, and the gate commits exactly those, with the approval's material equal to them.
  - A *reject* or *respond* decision becomes the `ToolMessage` the model sees.
  - The approval and the effect are one record, which is the property LangGraph's HITL doesn't have.

### Plain LangGraph graphs and the functional API

For a hand-built `StateGraph`, or for `@entrypoint`/`@task`, `MzMiddleware` doesn't apply. The seams are the model and tools the nodes call:

- **Models:** `durable_model(chat_model)` returns a `Runnable` that wraps the model at the `ainvoke` level, above `agenerate`. Its `bind_tools` and `with_structured_output` bind on the inner model and keep the wrapper outermost. Calls are memoized on the same id-free canonical document.
- **Tools:** `tool_as_lc`, `action_as_lc` and `as_langchain_tools()` work in a hand-built `ToolNode` as they do in `create_agent`. No prefetch here, since there's no model-response seam, so parallel tool calls cost a pass each. `max_concurrency=1` is the honest default.
- **`@task`:** without a checkpointer it is not memoized, and it re-runs every pass. A `@task` that does I/O must call a `@tool` or `@action` inside it. The runner can't detect this; the docs say it. There's a lint for `@task` bodies that await network clients.
- **Node retries:** LangGraph `retry_policy` on a node is refused, as Temporal refuses it. A retry re-runs the node, and the node's tool calls are already retried by the endpoint.
- **Terminal errors:** `GraphRecursionError` and `InvalidUpdateError` are terminal step errors, as in Restate.

### langchain-mcp-adapters

People using `MultiServerMCPClient` have two ways in:

- **Preferred: `mcp.wrap(url)` and `wrapped.as_langchain_tools()`.** You get the lockfile, pinned descriptions, `bind`, and the read/write split from [Wrapping a URL](#wrapping-a-url).
- **Drop-in: `MultiServerMCPClient(..., tool_interceptors=[mz_interceptor(principal=...)])`.**
  - The adapter copies MCP annotations into `tool.metadata` (`langchain_mcp_adapters/tools.py:509`). The interceptor uses them to classify the call:
    - `readOnlyHint: true` is a memoized read;
    - everything else is a gated write under `writes="approve"`.
  - The interceptor raises `Suspend` *outside* the MCP session's anyio task group, which might otherwise wrap it in a `BaseExceptionGroup` (not verified).
  - The gap: the model sees the live descriptions from `get_tools()`, so a rug pull reaches it. The interceptor can withhold a call whose definition drifted from a lock, but it can't stop the description being shown. This path is "wrapping a client" with one more hole, and the docs say so.

### Tracing and callbacks

Every pass fires the callbacks again with new run ids: `on_chain_start`, `on_llm_*`, and `on_tool_error` for every `Suspend`. Left alone, LangSmith shows a duplicate trace per pass, full of errors.

- Inside a step, the runner sets `tracing_context(enabled=False)` and filters callbacks: it drops events whose error is an `Interrupt`, and events for answers read from the record.
- Real traces come from the endpoint, where the model and tool calls actually run, once. This is the same choice as the OpenAI integration.
- Temporal's LangSmith plugin does the opposite: deterministic run ids, and no posting during replay. That needs a notion of "replaying" that our runs don't have; every read of a recorded answer looks the same.

### Compared with the OpenAI Agents integration

| | OpenAI Agents SDK | LangChain / LangGraph |
|---|---|---|
| Seam | a replacement runner and model provider (SDK hook marked experimental) | middleware (public API) for `create_agent`; a `Runnable` wrapper for graphs |
| Native durability to displace | none | the checkpointer, `interrupt`, `@task` caching |
| Where `Suspend` breaks | sibling tool tasks are cancelled | chat model `agenerate`, node `error_handler`s, sibling `Send` tasks are cancelled |
| Parallel reads | prefetch in the model stub | prefetch in `awrap_model_call` (agents only) |
| HITL | `needs_approval` → `ctx.approval` | `interrupt` / HITL middleware → `ctx.approval`, material-bound |

LangChain's seam is the more stable of the two, since middleware is public API. The integration also has more to take over, because LangGraph already does part of an engine's job.

## v1 scope

0. `mcp.wrap(url)` and `ctx.mcp.agent(...)`, with the inferred defaults, a lockfile written by `mz-agents dev`, and auth discovered from the 401.
0. `mcp.wrap(client_factory, name=, principal=)` with exception-type classification, and `ctx.mcp.session(...)` as a drop-in recorded session.
1. Streamable HTTP servers. `Bearer` or `ClientCredentials` auth. Lockfile required.
2. One `@tool` per read and one `@action` per write, expanded offline. `tools-list` is memoized at body level.
3. Reads keyed with `tool_use_id`, definition hash and principal. 32 KiB streaming cap. Default expiry for user-authored content.
4. Writes are commit-only, keyed on (scope, `tool_use_id`), with `bind`, `authorize`, `approval`, `budget` and `settle`. Unknown means in doubt, never re-sent.
5. `catalog.run` with parallel `tool_use` blocks, one tagged result per block, and an explicit `on_write`.
6. The error classification above. Server-to-client requests rejected.
7. `FakeServer`, `mz-agents mcp lock/check`, and the `mcp_calls` view with its grants.
8. The documented fit statement and sizing.

**Deferred:**

- stdio
- delegated auth
- MRTR and elicitation through `ctx.approval`
- MCP tasks
- resources
- `subscriptions/listen`
- maintain/undo
- history by reference

## Later

- **MCP tasks** (an extension in 2026-07-28, experimental core in 2025-11-25) fit durable writes best. The server durably creates a task before it answers, and the spec tells clients to persist task IDs. A write would record the task ID as the effect's in-flight state, poll `tasks/get` on resume instead of re-issuing, and treat a purged task as unknown. This shrinks the "unknown" window to the call that creates the task.
- **MRTR elicitation** maps to `ctx.approval`. Record the `input_required` result as the answer, show the input requests as quoted untrusted content (URL mode forbidden), and call again with `inputResponses` and the echoed `requestState`. Key the retry on the responses. Expect a new `input_required` when a slow reviewer outlives the server's `requestState` TTL. For a write, the original call and its retries are one effect.
- **History by reference.** Pass the model tool a chain of result fingerprints rather than the whole history, which makes stored bytes linear. This is an engine change.
- **`subscriptions/listen`** would let the runtime expire catalog and resource answers when the server says they changed. It is the one reactive piece MCP could add, and it needs the runtime to hold connections. That is a change of topology.

## Appendix: review findings and dispositions

The four reviews ran independently against revision 1. Findings that more than one reviewer raised are merged. Severity is the highest any reviewer gave.

| # | Finding | Sev. | Disposition |
|---|---|---|---|
| 1 | `ctx.maintain` inside a step raises `UsageError`, and the sketch's loop is in a step | blocker | Maintain/`Undo` removed from v1 |
| 2 | Model-chosen business keys: same key with other args in one run → `UsageError` on every replay; across cases → `hold` conflict; after send → the model is told a different write succeeded | blocker | Keys are (scope, `tool_use_id`) plus bound args only |
| 3 | A read after a write returns the answer recorded before the write, so the model retries the write | blocker | `tool_use_id` in the read key |
| 4 | Parallel `tool_use` blocks unsupported. A missing `tool_result` gives a 400 and a failed step. | blocker | `catalog.run` over all blocks via `ctx.all` |
| 5 | Retrying a write after timeout or stream loss repeats it. Disconnect is not cancellation, and cancellation is best-effort. | blocker | In doubt → unknown, never re-sent; `reconcile=` |
| 6 | Model-chosen args reach any target through one service token (exfiltration) | blocker | `bind`, `authorize`, approval by default, token per trust zone |
| 7 | Read keys omit principal, credential and server origin | blocker | Principal in the key; pool keyed per principal |
| 8 | The generic `call` tool lets `/tool` run a write ungated | blocker | One declaration per tool; `/tool` checks `reads` |
| 9 | "Description changes don't invalidate" is the rug-pull vector | blocker | Lockfile; pinned descriptions only |
| 10 | The catalog is a memoized answer, not a seal. It is scoped per step instance, so it re-lists and re-keys every turn. | major | Listed at body level and passed in |
| 11 | Catalog `expire_after` re-asks the model after writes before the seal, and is inert after it | major | Removed; refresh by re-lock and rollout |
| 12 | Expanding declarations from a live `tools/list` makes the manifest depend on the network, and replicas diverge | major | Offline expansion from the declaration and lockfile |
| 13 | `-32602` / tool removed → `PermanentError` → case fails every `error_retry`, indefinitely | major | `tool_changed` result to the model |
| 14 | Bad model args raise `UsageError` in `_effect_args` and `decode_args` | major | Validated in `catalog.run` → `invalid_args` |
| 15 | `isError` on a write would be recorded `confirmed` and the key held. Other effect errors not mapped. | major | `isError` → failed; every `EffectError` → tagged result |
| 16 | `redact=` sends `"<redacted>"` to the server, leaks through history, and its hash is brute-forceable | major | Removed; secret references resolved at send |
| 17 | Answers are memoized forever, so a poisoned or transient-`isError` answer is permanent | major | Default expiries; `is_transient` hook; `mz-agents forget` |
| 18 | 256 KiB cap: quadratic storage, close to the 16 MiB invocation limit, overflows the model context | major | 32 KiB streaming cap; sizing documented |
| 19 | No latency or fit statement | major | [Fit](#fit) |
| 20 | Implicit read/write dispatch hides which call is gated | major | Explicit `on_write`; tagged result type |
| 21 | Long calls hit the 48 s batch deadline and are re-billed; inline answering holds pool connections | major | Per-tool `timeout=` honoured by the runtime; separate `EndpointClient` for model and MCP tools (open question) |
| 22 | No rate-limit, outage or auth classification | major | [Errors](#errors) table; `RetryAfterError`; `max_concurrency` |
| 23 | Spec revision outdated: sessions gone, MRTR replaces server requests, sampling deprecated | major | [Protocol revisions](#protocol-revisions-and-transports); support both |
| 24 | `readOnlyHint` check fails nearly everywhere because the default is `false` | major | Flag only explicit contradictions, at `check` time |
| 25 | Reclassifying a tool in a rollout repeats a write; removing a write orphans its effects | major | `rollout plan` warning; tombstone actions |
| 26 | Testing absent | major | `FakeServer`, cassettes, `mcp check` |
| 27 | View joins raw `results` (duplicates), omits `error`, wrong prefix, readable by anyone | major | Rewritten; separate schema and grants |
| 28 | Static env Bearer misses refresh, audience binding, delegated access | major | Provider interface; delegated deferred |
| 29 | stdio missing; stdio in a replicated endpoint answers from local disk | major | Refused in v1 |
| 30 | SSRF via `resource_link`, OAuth discovery, redirects | major | Never followed; origin-pinned auth |
| 31 | Server-to-client requests must be rejected, not just not advertised | major | Endpoint rejects all |
| 32 | Stateful servers can't be detected under 2026-07-28; recorded handles expire | major | Flag dropped; documented; short expiry |
| 33 | Malicious server resource exhaustion | major | Caps listed under [Security model](#security-model) |
| 34 | `_meta` key should be reverse-DNS and is inert unless the server reads it | minor | Never basis for `Idempotent` |
| 35 | Tool names allow `.`/`-`; `/` breaks parsing | minor | Escaped; `/` rejected |
| 36 | `catalog.for_model()` tied to the Anthropic format; names collide across servers | minor | Neutral `ToolSpec`, adapters, server-prefixed |
| 37 | `notifications/cancelled` on timeout has no mechanism | minor | Claim dropped |
| 38 | `structuredContent` not validated; may be any JSON value in 2026-07-28 | minor | Validated against the pinned `outputSchema` |
| 39 | `x-mcp-header` mirrors args into HTTP headers | minor | Covered by secret references; drop rule applied at catalog time |
| 40 | `commit_only=True` redundant | minor | Gone with maintain |

**Kept against a reviewer suggestion.** One reviewer proposed keying writes on (case, call ordinal). This revision uses `tool_use_id`: it is equally deterministic under replay, and it survives a model turn that issues several writes in a different order on a re-ask.

## Open questions

0. LangGraph without a checkpointer replays every superstep on each pass. Is that acceptable, or should a later version implement `BaseCheckpointSaver` over the engine? That would need deterministic checkpoint and task ids, which means patching LangGraph's `uuid6` and time sources, as Temporal patches randomness for its LangSmith plugin. Restate instead runs a real checkpointer with `durability="sync"`, which trades our "engine is the only source of truth" for skipping the replay.
0. Should the OpenAI Agents integration ship before or after MCP wrapping? It reuses everything here (the model `@tool`, gated writes, `mcp.wrap`), so after is cheaper. But it is the more recognizable entry point, and it is what Temporal users will compare against. It depends on `set_default_agent_runner`, which the SDK marks experimental. Temporal accepts that risk too.
0. Drop-in sessions key on call ordinal. Is detecting a shifted ordinal (the `NondeterministicMcpCall` check, which compares the recorded tool name and args at each ordinal) enough? The alternative is to make `ctx.mcp.session` usable only from code that also routes its model through `ctx.mcp.model`.
0. Is binding by argument-name match too clever? It is what makes `wrap` safe to use with `writes="commit"`, but a server whose `owner` means something else than the case's `owner` gets a silently wrong argument. The alternative is to bind only names the developer lists, which costs one line per server.
1. Where do model and MCP tool calls run? On the existing `EndpointClient` with per-tool timeouts, or on a separate client with `eager_calls=0`, so that 16 agent cases can't starve other workflows' invocations?
2. Is `bind` enough for multi-tenant writes, or should `authorize` be mandatory for every write without approval?
3. Should `share_across_stays=False` be the default for MCP reads? It costs re-asking on a row that returns, and it closes the row-key-reuse leak.
4. Should the core SDK or a separate `mz_agents.mcp` extra own this? Leaning towards an extra, since it pulls in `mcp` 2.x.
5. Do MCP tasks belong in v1, given they remove most of the "unknown" window for long-running writes, or does the extension's maturity argue for waiting?
