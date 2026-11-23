import { createServer, type Server } from "node:http";
import { timingSafeEqual } from "node:crypto";
import { Core, MzAgentsError, failed, protocol } from "./core.js";
import { Ctx } from "./ctx.js";
import { Workflow, type View } from "./declarations.js";
import { dumps, loads, type Document } from "./values.js";

export interface Executable {
  name: string;
  hasCheck?: boolean;
  runCheck?(ctx: Ctx, args: unknown): unknown;
  runUndo?(ctx: Ctx, input: Record<string, unknown>): unknown;
  decl(): Document;
  prepare(args: unknown, key: string): () => unknown;
}
export class Endpoint {
  readonly workflows: Map<string, Workflow>;
  private readonly actions: Map<string, Executable>;
  private readonly tools: Map<string, Executable>;
  private readonly declarations: Document;
  constructor(workflows: Workflow[], readonly options: { codeVersion: string; actions?: Executable[]; tools?: Executable[]; views?: View<unknown>[]; secret?: string }) {
    this.workflows = new Map(workflows.map(w => [w.name, w]));
    this.actions = new Map((options.actions ?? []).map(a => [a.name, a]));
    this.tools = new Map((options.tools ?? []).map(t => [t.name, t]));
    if (this.workflows.size !== workflows.length || this.actions.size !== (options.actions?.length ?? 0) || this.tools.size !== (options.tools?.length ?? 0)) throw new TypeError("Duplicate declaration name");
    if (workflows.some(w => !w.body)) throw new TypeError("Every workflow needs a body");
    const views = [...(options.views ?? [])];
    for (const workflow of workflows) if (workflow.options.cases && !views.includes(workflow.options.cases)) views.push(workflow.options.cases);
    this.declarations = { protocol: 1, sdk: { name: "mz-agents-typescript-v2", version: "0.0.1" }, code_version: options.codeVersion,
      workflows: workflows.map(w => ({ name: w.name, cases: w.options.cases ? { relation: w.options.cases.relation, key: w.options.cases.key, columns: w.options.cases.columns } : null,
        check: null, undo: null, revisit: null, uses: { actions: [...this.actions.keys()], tools: [...this.tools.keys()],
          children: w.options.children?.map(c => typeof c === "string" ? c : c.name) ?? workflows.filter(other => other !== w).map(w => w.name) } })),
      views: views.map(v => ({ relation: v.relation, key: v.key, columns: v.columns })),
      actions: [...this.actions.values()].map(a => a.decl()), tools: [...this.tools.values()].map(t => t.decl()) };
    this.declarations = protocol("prepare_manifest", { manifest: this.declarations, checks: [...this.actions.values()].filter(a => a.hasCheck).map(a => a.name), revisits: workflows.filter(w => w.revisitBody).map(w => w.name) }) as Document;
    for (const decl of this.declarations.workflows as Document[]) {
      if (this.workflows.has(decl.name as string)) continue;
      const workflow = new Workflow(decl.name as string);
      if (decl.check) {
        const action = this.actions.get((decl.check as Document).action as string)!;
        workflow.run((ctx, input) => action.runCheck!(ctx, (input as Record<string, unknown>).args));
      } else if (decl.undo) {
        const action = this.actions.get((decl.undo as Document).action as string)!;
        workflow.run((ctx, input) => action.runUndo!(ctx, input as Record<string, unknown>));
      } else {
        workflow.run(this.workflows.get((decl.revisit as Document).workflow as string)!.revisitBody!);
      }
      this.workflows.set(workflow.name, workflow);
    }
  }
  manifest(): Document { return loads(dumps(this.declarations)) as Document; }
  async invoke(request: string | Record<string, unknown>): Promise<Document> {
    const text = typeof request === "string" ? request : dumps(request);
    const req = loads(text) as { workflow: string; case_id: string; read_at: number; reason: string };
    const core = new Core(text, dumps(this.declarations));
    const workflow = this.workflows.get(req.workflow)!;
    const ctx = new Ctx(core, workflow, req.case_id, new Date(req.read_at), req.reason);
    ctx.undoAction = (ctx, entry) => this.actions.get(entry.action as string)!.runUndo!(ctx, entry);
    let result = await ctx.capture(() => {
      const input = ctx.unwrap(core.send("input"));
      const codec = workflow.options.input ?? workflow.options.cases?.row;
      return workflow.body!(ctx, codec ? codec.parse(input) : input);
    });
    if (result.status === "ready" && ctx.pending.some(p => p.required && !p.awaited)) result = failed(new TypeError("An SDK operation was never awaited"));
    if (result.status !== "ready") core.send("stop", { outcome: result });
    return ctx.unwrap(core.send("finish", { output: result.status === "ready" ? result.value : null })) as Document;
  }
  async execute(kind: "act" | "tool", request: Record<string, unknown>): Promise<Document> {
    protocol("validate_body_request", {kind, request});
    const declaration = (kind === "act" ? this.actions : this.tools).get(request[kind === "act" ? "action" : "tool"] as string);
    if (!declaration) throw new TypeError("Unknown action or tool");
    let run: () => unknown;
    try {
      if (kind === "tool" && declaration.decl().version !== request.version) throw new TypeError("Tool version mismatch");
      run = declaration.prepare(request.args, request.idempotency_key as string);
    } catch (error) { return failure(error, "permanent"); }
    let result: unknown;
    try { result = await run(); }
    catch (error) {
      const cls = protocol("classify_failure", { kind, stage: "body", error_kind: error instanceof Error ? error.name : "Error",
        idempotent: (declaration.decl().idempotency as Document)?.kind === "idempotent" }) as string;
      return failure(error, cls);
    }
    try { return loads(dumps({ status: "ok", result: result ?? null })) as Document; }
    catch (error) { return kind === "act" ? { status: "ok", result: null } : failure(error, "permanent"); }
  }
}
function failure(error: unknown, classification: string): Document {
  return { status: "error", class: classification, error: { type: error instanceof Error ? error.name : "Error", message: String(error), traceback: null } };
}
/** Start explicitly: importing a v2 package never opens a listener. */
export function serve(endpoint: Endpoint, port = 8765, host = "127.0.0.1"): Server {
  const server = createServer(async (request, response) => {
    response.setHeader("content-type", "application/json");
    const reply = (code: number, value: unknown) => { response.writeHead(code); response.end(dumps(value)); };
    if (request.url === "/healthz") { reply(200, { ok: true }); return; }
    if (request.headers["mz-agents-protocol"] !== "1") { reply(426, { error: { type: "protocol_version", supported: [1] } }); return; }
    const secret = endpoint.options.secret;
    if (secret) {
      const expected = Buffer.from(`Bearer ${secret}`), given = Buffer.from(request.headers.authorization ?? "");
      if (given.length !== expected.length || !timingSafeEqual(given, expected)) { reply(401, { error: { type: "unauthorized" } }); return; }
    }
    try {
      if (request.url === "/manifest" && request.method === "GET") { reply(200, endpoint.manifest()); return; }
      if (!["/invoke", "/act", "/tool"].includes(request.url ?? "") || request.method !== "POST") { reply(404, { error: { type: "not_found" } }); return; }
      const chunks = [];
      for await (const chunk of request) chunks.push(Buffer.from(chunk));
      const text = Buffer.concat(chunks).toString("utf8");
      const value = request.url === "/invoke" ? await endpoint.invoke(text) : await endpoint.execute(request.url!.slice(1) as "act" | "tool", loads(text) as Record<string, unknown>);
      reply(200, value);
    } catch (error) {
      const status = error instanceof MzAgentsError && error.kind === "VersionMismatch" ? 409 : error instanceof MzAgentsError && error.kind === "NotFound" ? 404 : 400;
      const type = status === 409 ? "code_version" : status === 404 ? "not_found" : "bad_request";
      reply(status, { error: { type, message: String(error) } });
    }
  });
  return server.listen(port, host);
}
