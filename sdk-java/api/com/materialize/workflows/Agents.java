package com.materialize.workflows;

import com.materialize.workflows.internal.host.Answer;
import com.materialize.workflows.internal.host.Left;
import com.materialize.workflows.internal.host.Remembered;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

/**
 * Runs the functions that the core writes for an agent. {@code NAME} runs the loop {@code NAME$turn}, for a
 * case that a caller passes or for a row of a view. Each step of that loop asks the model once or runs one
 * tool. The core decides which, and what the model hears.
 *
 * <p>The prompt, the account and each tool get a fresh decoding of the case, so none of them sees what
 * another did to its own copy.
 */
final class Agents {
    private static final System.Logger LOG = System.getLogger(Agents.class.getName());

    /** The code of one agent, with its tools by name. Without an account the name of the agent stands in. */
    record Bound<C, O>(
            Agent<C, O> agent, Map<String, BoundTool<C, ?, ?>> tools, Optional<Function<C, String>> account) {
        Bound {
            tools = Map.copyOf(tools);
        }
    }

    record BoundTool<C, A, R>(Tool<A, R> tool, ToolHandler<C, A, R> handler) {}

    private Agents() {}

    static String turn(String agent) {
        return agent + "$turn";
    }

    /** The function {@code NAME}. Its arguments are the case and the prompt. */
    static String run(Host host, Agent<?, ?> agent, String arguments) {
        var given = Json.items(arguments);
        return run(host, agent, given.get(0), given.get(1));
    }

    /** The function {@code NAME} of an agent over a view. Its argument is the row, in any spelling. */
    static <C> String follow(Host host, Agent<C, ?> agent, Function<C, String> prompt, String row) {
        // Equal cases have equal text, so a column that the record leaves out does not repeat the turns.
        String subject = Json.write(Json.read(row, agent.subject()), agent.subject());
        return run(host, agent, subject, Json.quote(derive(agent, "prompt", prompt, subject)));
    }

    /** Asks the code of the application for a text about a case. */
    private static <C> String derive(Agent<C, ?> agent, String what, Function<C, String> from, String subject) {
        String text = from.apply(Json.read(subject, agent.subject()));
        if (text == null) {
            throw new IllegalStateException(agent + ": the " + what + " is null");
        }
        return text;
    }

    private static String run(Host host, Agent<?, ?> agent, String subject, String prompt) {
        Plan fresh = host.plan("agent", "{}");
        String input = Json.object("case", Json.quote(subject), "prompt", prompt);
        var end = Json.members(Loops.run(host, turn(agent.name()), state(fresh), input));
        boolean answered = end.get("stopped").equals("null");
        var proposals = Json.members(end.get("proposals")).values();
        return Json.object(
                "detail", end.get("detail"),
                "output", answered ? end.get("output") : "null",
                "proposals", Json.array(proposals.toArray(String[]::new)),
                "stopped", end.get("stopped"));
    }

    /** The function {@code NAME$turn}. Its arguments are those of a loop step. */
    static <C, O> String step(Host host, Bound<C, O> bound, String arguments) throws EffectUnknownException {
        Agent<C, O> agent = bound.agent();
        var given = Json.items(arguments);
        String state = Json.text(given.get(1));
        var input = Json.members(Json.text(given.get(2)));
        String subject = Json.text(input.get("case"));

        var limits = new ArrayList<String>();
        agent.limits().forEach((name, limit) -> limits.addAll(List.of(name, String.valueOf(limit))));
        Plan plan = host.plan(
                "agent", Json.object("limits", Json.object(limits.toArray(String[]::new)), "state", state));
        String[] tools = agent.tools().keySet().stream().map(Json::quote).toArray(String[]::new);
        plan.send("next", Json.object("tools", Json.array(tools)));
        switch (plan.kind()) {
            case "use" -> {
                var call = Json.members(plan.fields().get("call"));
                C fresh = Json.read(subject, agent.subject());
                BoundTool<C, ?, ?> tool = bound.tools().get(Json.text(call.get("tool")));
                use(host, plan, tool, fresh, call.get("arguments"), Json.members(state).get("effects"));
            }
            case "prepare" -> {
                String account = bound.account()
                        .map(from -> derive(agent, "account", from, subject))
                        .orElse(agent.name());
                ask(host, plan, agent, account, input.get("prompt"));
            }
            default -> {
                // The core has answered a call that cannot run, or the run is over.
            }
        }
        boolean stop = Json.read(plan.fields().get("stop"), boolean.class);
        return Loops.reached(stop, Json.read(given.get(0), long.class), state(plan));
    }

    /** What the next step of the run starts from. */
    private static String state(Plan plan) {
        return Json.members(plan.send("state", "{}")).get("state");
    }

    private static <O> void ask(Host host, Plan plan, Agent<?, O> agent, String account, String prompt)
            throws EffectUnknownException {
        String[] specs = agent.tools().values().stream().map(Tool::spec).toArray(String[]::new);
        plan.send("request", Json.object("task", Json.object(
                "account", Json.quote(account),
                "agent", Json.quote(agent.name()),
                "instructions", Json.quote(agent.instructions()),
                "output", agent.outputSchema(),
                "prompt", prompt,
                "tools", Json.array(specs))));
        if (!plan.kind().equals("ask")) {
            return;
        }
        String request = Json.text(plan.fields().get("request"));
        String reply;
        try {
            reply = host.observe(agent.model().name(), Json.array(request));
        } catch (EffectRefusedException refused) {
            plan.send("unanswered", Json.object("reason", Json.quote(message(refused))));
            return;
        }
        plan.send("replied", Json.object("reply", reply));
        if (!plan.kind().equals("check")) {
            return;
        }
        String answer;
        try {
            String written = ModelSchema.arguments(agent.output(), plan.fields().get("output"));
            answer = Json.write(check(written, agent.outputType(), agent.output()), agent.output());
        } catch (IllegalArgumentException invalid) {
            plan.send("rejected", Json.object("reason", Json.quote(message(invalid))));
            return;
        }
        plan.send("accepted", Json.object("output", answer));
    }

    /** Runs one call. Whatever goes wrong with it is for the model to hear. */
    private static <C, A, R> void use(
            Host host, Plan plan, BoundTool<C, A, R> bound, C subject, String arguments, String effects) {
        Tool<A, R> tool = bound.tool();
        host.enter(Export.tool(tool), remembered(effects));
        A given;
        try {
            String complete = ModelSchema.arguments(tool.arguments(), arguments);
            given = check(complete, tool.argumentsType(), tool.arguments());
        } catch (IllegalArgumentException invalid) {
            used(host, plan, tool, "invalid", Json.quote(message(invalid)));
            return;
        }
        String kind = "content";
        String value;
        try {
            String result = Json.write(bound.handler().run(host, subject, given), tool.result());
            value = tool.proposes().isPresent() ? propose(plan, tool.proposes().get(), result) : result;
        } catch (Host.Misuse mistake) {
            throw mistake;
        } catch (ToolException | EffectRefusedException told) {
            kind = "failure";
            value = Json.quote(message(told));
        } catch (EffectUnknownException doubt) {
            kind = "unknown";
            value = Json.quote(message(doubt));
        } catch (Exception other) {
            // The message could hold anything, so only the log gets it.
            LOG.log(System.Logger.Level.WARNING, tool + " failed", other);
            kind = "unexpected";
            value = Json.quote(other.getClass().getSimpleName());
        }
        used(host, plan, tool, kind, value);
    }

    /** Report both the callback outcome and any effects the callback left pending. */
    private static void used(Host host, Plan plan, Tool<?, ?> tool, String kind, String value) {
        Left left = host.leave();
        boolean acts = !tool.grants().actions().isEmpty() || !tool.grants().holds().isEmpty();
        plan.send("used", Json.object(
                kind, value,
                "acts", Boolean.toString(acts),
                "left", Json.object(
                        "effects", effects(left.getEffectsMap()),
                        "refusal", text(left.hasRefusal() ? left.getRefusal() : null),
                        "unknown", text(left.hasUnknown() ? left.getUnknown() : null))));
    }

    /** Records a target for the workflow and returns what the model hears. */
    private static String propose(Plan plan, Action<?, ?> action, String target) {
        String[] fields = action.key().fields().stream().map(Json::quote).toArray(String[]::new);
        try {
            return plan.send("propose", Json.object(
                    "action", Json.quote(action.name()),
                    "by", Json.object("fields", Json.array(fields)),
                    "payload", Json.quote(target)));
        } catch (Plan.Refused declined) {
            throw new ToolException(declined.getMessage());
        }
    }

    /** Reads what a model wrote. The message of the exception is for the model. */
    private static <T> T check(String json, ValueType type, Class<T> as) {
        var problems = Json.problems(json, type);
        if (!problems.isEmpty()) {
            throw new IllegalArgumentException(String.join("; ", problems));
        }
        try {
            return Json.read(json, as);
        } catch (IllegalArgumentException rejected) {
            // The constructor of a record has checks of its own, and their message is the useful one.
            throw rejected.getCause() instanceof IllegalArgumentException reason
                    ? reason
                    : new IllegalArgumentException("The value is not accepted.");
        }
    }

    private static String message(Exception problem) {
        String message = problem.getMessage();
        return message == null || message.isEmpty() ? problem.getClass().getSimpleName() : message;
    }

    private static String text(String text) {
        return text == null ? "null" : Json.quote(text);
    }

    /** Writes the requests of a run as the core keeps them in its state. */
    private static String effects(Map<String, Remembered> effects) {
        var members = new ArrayList<String>();
        effects.forEach((key, effect) -> {
            Answer answer = effect.getAnswer();
            members.add(key);
            members.add(Json.object(
                    "kind", Json.quote(effect.getKind()),
                    "promote_after_ms",
                            effect.hasPromoteAfterMs() ? String.valueOf(effect.getPromoteAfterMs()) : "null",
                    "refusal", text(answer.hasRefusal() ? answer.getRefusal() : null),
                    "result", text(answer.hasResult() ? answer.getResult() : null),
                    "target", Json.quote(effect.getTarget()),
                    "unknown", text(answer.hasUnknown() ? answer.getUnknown() : null)));
        });
        return Json.object(members.toArray(String[]::new));
    }

    private static Map<String, Remembered> remembered(String effects) {
        var known = new HashMap<String, Remembered>();
        Json.members(effects).forEach((key, json) -> {
            var effect = Json.members(json);
            var out = Remembered.newBuilder()
                    .setKind(Json.text(effect.get("kind")))
                    .setTarget(Json.text(effect.get("target")));
            present(effect, "promote_after_ms").ifPresent(delay -> out.setPromoteAfterMs(Long.parseLong(delay)));
            var answer = out.getAnswerBuilder();
            present(effect, "result").map(Json::text).ifPresent(answer::setResult);
            present(effect, "refusal").map(Json::text).ifPresent(answer::setRefusal);
            present(effect, "unknown").map(Json::text).ifPresent(answer::setUnknown);
            known.put(key, out.build());
        });
        return known;
    }

    private static Optional<String> present(Map<String, String> members, String name) {
        return Optional.ofNullable(members.get(name)).filter(value -> !value.equals("null"));
    }
}
