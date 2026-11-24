# Sketch: durably recording MCP clients

Status: sketch, not a plan of record. 2026-11-24.

## The question

A workflow that acts as an MCP client (an agent loop whose model can call the tools of one or more MCP servers) should get the same guarantees as any other workflow: a re-run asks nobody twice, a write goes out once through the gate, and every exchange is a row you can query. What would that look like?

The short answer: **no new engine concept.** An MCP `tools/call` is either a tool answer (a read, memoized in `requests` / `results`) or an effect (a write, admitted by the gate). The work is in the SDK and the endpoint: declaring a server, deciding which of its tools are reads and which are writes, and choosing the memo keys. The runtime keeps calling `/tool` and `/act` and never speaks MCP, just as it never calls a model.

## Shape of the API

```python
from mz_agents import mcp

github = mcp.server(
    "github",
    url="https://api.githubcopilot.com/mcp/",
    auth=mcp.Bearer(env="GITHUB_TOKEN"),        # resolved in the endpoint, never recorded
    version="2026-11",                          # bump to stop reusing recorded answers
    reads={"get_issue", "list_issues", "search_code", "get_file_contents"},
    writes={
        "create_issue": mcp.Write(key=("owner", "repo", "title"), commit_only=True),
        "add_labels":   mcp.Write(key=("owner", "repo", "issue_number"),
                                  undo=mcp.Undo("remove_labels", args=lambda a, _r: a)),
    },
    unlisted="refuse",                          # tools in neither set are hidden from the model
)

endpoint = Endpoint([triage_wf], mcp=[github], ...)
```

`mcp.server(...)` expands at endpoint start into ordinary declarations:

| MCP thing | Becomes | Name |
|---|---|---|
| `tools/list` | a `@tool` | `mcp.github/tools.list` |
| a tool in `reads` | one generic `@tool` | `mcp.github/call` |
| a tool in `writes` | one `@action` per tool | `mcp.github/create_issue` |
| an `undo` | an `@action` named in the write's `undo=` | `mcp.github/remove_labels` |

So the manifest, `mz-agents why`, the audit views and the tests see nothing new.

### Using it from a body

```python
@wf.step
async def investigate(ctx: Ctx, ticket: Ticket) -> Finding:
    catalog = await ctx.mcp.tools(github)             # recorded tools/list, fixed for this step
    history = [user_msg(ticket)]
    for _ in range(MAX_TURNS):
        turn = await ctx.tool(agent_turn, history, catalog.for_model())
        if turn.answer is not None:
            return turn.answer
        result = await ctx.mcp.call(github, turn.tool, turn.arguments, catalog=catalog)
        history = [*history, turn.as_message(), result.as_tool_result()]
    return FALLBACK
```

`ctx.mcp.call` dispatches on the server's declaration:

- **read** → `ctx.tool(mcp.github/call, tool, arguments, schema_hash)`. Memoized like any tool.
- **write** → `ctx.commit(mcp.github/<tool>, args)` (or `ctx.maintain` when the write declares an `undo`, and the caller asks for it). The run waits at the gate; the awaited handle returns the recorded `CallToolResult`.
- **unlisted / unknown** → no call; returns a synthetic `isError` result ("tool not allowed") so the model can recover. Recorded only through the model turn that asked for it.

Because the result goes back into `history`, and `history` is the memo key of the next model turn, the whole loop replays from recorded answers, exactly like [the agent-loop pattern](../guide/patterns/agent-loop.md).

## What is recorded, and under which key

| Exchange | Fingerprint inputs | Stored in |
|---|---|---|
| `initialize` | not recorded; per-connection plumbing in the endpoint | – |
| `tools/list` | server name, server `version=`, cursor-flattened | `requests`/`results`, `kind=tool` |
| read `tools/call` | server, tool name, **hash of the tool's `inputSchema`**, arguments | same |
| write `tools/call` | action `mcp.<server>/<tool>`, business key from `Write(key=...)` | effects (gate), result on the confirmed effect |

Notes on the keys:

- **Schema hash in the read key.** If the server changes a tool's input schema, old answers stop being reused without anyone bumping `version=`. Description-only changes do not invalidate.
- **The catalog is a sealed step output**, not re-listed per run. Otherwise a server that reorders `tools/list` changes the model prompt, which changes the memo key of every later model turn and re-asks the model. `ctx.mcp.tools(github, expire_after=...)` opts into refresh for long cases; a changed catalog only matters to steps that have not sealed.
- **`isError: true` is an answer, not a failure.** It is recorded and handed to the model. Only transport errors, timeouts and JSON-RPC errors are retried under the tool's `Retry`; a JSON-RPC `-32602` (invalid params) is `PermanentError`.
- **Large content.** `CallToolResult.content` can hold images, audio and embedded resources. Inline up to a cap (say 256 KiB); above it the endpoint returns a truncated text block plus a content hash, and the full payload is not recorded. A later phase could add a `blobs` table keyed by hash.

## Reads vs writes: why the developer decides

MCP tool annotations (`readOnlyHint`, `destructiveHint`, `idempotentHint`, `openWorldHint`) are, per the spec, untrusted hints. They are useful as a **default suggestion at `mz-agents dev` time** (print "these 3 tools say readOnly, these 5 don't; classify them") and as a **startup check** (fail if a tool in `reads` claims `readOnlyHint: false`). They never decide on their own, because misfiling a write as a read means it can be called any number of times, with no gate.

Writes default to `NotIdempotent()`, since MCP has no idempotency-key convention. When a server supports one, `Write(idempotency=Idempotent(ttl=...), key_arg="idempotency_key")` puts the effect ID into that argument, or into `_meta["mz-agents/idempotency-key"]` for servers that read `_meta`.

`maintain` needs an undo, and MCP gives none. A write is `commit_only` unless it names an `mcp.Undo(...)` mapping to another tool on the same server. That is enough for label/assign/lock style tools and honest about everything else.

## Things MCP has that don't fit, yet

- **Server-initiated requests.** Sampling, elicitation and roots arrive *during* a `tools/call`, inside the endpoint, after the body has already suspended. v1 does not advertise those client capabilities. A later version could map elicitation to `ctx.approval`: the endpoint answers the elicitation with `cancel`, records a `needs_input` answer carrying the schema, the body turns that into an approval, and re-calls with the person's answer as an extra argument (new memo key). Sampling could map to a model `@tool`, but only if the endpoint can block on it synchronously.
- **Stateful sessions.** MCP sessions (`Mcp-Session-Id`) are opportunistic connection reuse in the endpoint. A server whose tools depend on session state (a browser, a REPL) is not replayable: the recorded answers assume each call stands alone. Declare such servers with `stateful=True` and the SDK refuses them, with a pointer to running that loop outside mz-agents.
- **Resources and prompts.** `resources/read` fits as another read tool (`mcp.<server>/resource`, keyed by URI, with `expire_after`). Subscriptions and `list_changed` notifications could later expire the recorded catalog or resource answer early; that is the reactive piece MCP would add, and it needs the runtime to hold a connection, which it does not do today.
- **Progress and cancellation.** Ignored in v1. A `timeout=` on `ctx.mcp.call` maps to `ToolTimeoutError` as for any tool; the endpoint sends `notifications/cancelled` on its side.
- **Secrets in arguments.** Arguments are recorded in plain JSONB. Auth stays in `mcp.server(auth=...)`; a `redact=` list of argument names would hash those fields into the fingerprint but store `"<redacted>"`.

## What a query sees

A thin view, no new tables:

```sql
CREATE VIEW agents.mcp_calls AS
SELECT r.workflow,
       r.request ->> 'case'                     AS case_id,
       split_part(r.request ->> 'tool', '/', 1) AS server,
       r.request -> 'args' ->> 0                AS mcp_tool,
       r.request -> 'args' -> 1                 AS arguments,
       res.result -> 'isError'                  AS is_error,
       res.result -> 'structuredContent'        AS structured,
       r.at                                     AS asked_at,
       res.at                                   AS answered_at
FROM requests r
LEFT JOIN results res USING (fingerprint)
WHERE r.kind = 'tool' AND r.request ->> 'tool' LIKE 'mcp.%/call';
```

Writes already show up in the effects views under `action LIKE 'mcp.%'`.

## Open questions

1. One generic `mcp.<server>/call` tool for reads, or one `@tool` per MCP tool? Generic is simpler and survives catalog changes; per-tool gives per-tool `retry`/`expire_after` and nicer `why` output. Leaning generic, with per-tool overrides in `reads={name: mcp.Read(expire_after=...)}`.
2. Should the catalog the model sees be filtered by `reads ∪ writes` before the model turn? Yes by default; it also keeps the prompt (and so the memo key) stable when the server adds tools.
3. Does `ctx.mcp` belong in the core SDK or a separate `mz_agents.mcp` extra (it pulls in the `mcp` package)? Extra.
4. Should the runtime, not the endpoint, own MCP connections, so that `list_changed` and resource subscriptions can expire answers? That is the only part that changes the topology, and it can wait.
