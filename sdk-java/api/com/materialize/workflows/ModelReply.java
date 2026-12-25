package com.materialize.workflows;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.UnaryOperator;

/**
 * One turn of a model. It calls tools, answers or stops.
 *
 * {@snippet :
 * return ModelReply.calls(new ModelReply.ToolCall("c1", "look_up", "{\"zone\":\"West\"}"));
 * }
 *
 * <p>Components whose name ends in {@code Json} are JSON text as the model wrote it. A reply with malformed
 * JSON stops the run with {@link StopReason#SCHEMA}.
 *
 * @param calls the tools to run, in order
 * @param outputJson the final answer, if there are no calls
 * @param stopped why there is neither
 * @param detail more about that, for people
 * @param rawJson the provider's own form of the turn. The next request has it again, unchanged
 */
public record ModelReply(
        List<ToolCall> calls,
        Optional<String> outputJson,
        Optional<StopReason> stopped,
        String detail,
        Optional<String> rawJson) {
    /**
     * One tool that the model wants to use.
     *
     * @param id the ID that the result repeats
     * @param tool the name of the tool
     * @param argumentsJson a JSON object with the arguments. Nothing has checked them yet
     */
    public record ToolCall(String id, String tool, String argumentsJson) {
        /** Checks that nothing is null. */
        public ToolCall {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(tool, "tool");
            Objects.requireNonNull(argumentsJson, "argumentsJson");
        }
    }

    /** Checks the reason to stop. */
    public ModelReply {
        calls = List.copyOf(calls);
        Objects.requireNonNull(outputJson, "outputJson");
        Objects.requireNonNull(detail, "detail");
        Objects.requireNonNull(rawJson, "rawJson");
        if (stopped.isPresent() && (stopped.get() == StopReason.LIMIT || stopped.get() == StopReason.FAILED)) {
            throw new IllegalArgumentException("only a run stops with " + stopped.get());
        }
    }

    /**
     * Calls tools.
     *
     * @param calls the calls, in order
     * @return the reply
     */
    public static ModelReply calls(ToolCall... calls) {
        return new ModelReply(List.of(calls), Optional.empty(), Optional.empty(), "", Optional.empty());
    }

    /**
     * Gives the final answer.
     *
     * @param json a JSON object with the output type of the agent
     * @return the reply
     */
    public static ModelReply answer(String json) {
        return new ModelReply(List.of(), Optional.of(json), Optional.empty(), "", Optional.empty());
    }

    /**
     * Stops without an answer.
     *
     * @param reason refused, truncated or schema
     * @param detail more about it, for people
     * @return the reply
     */
    public static ModelReply stopped(StopReason reason, String detail) {
        return new ModelReply(List.of(), Optional.empty(), Optional.of(reason), detail, Optional.empty());
    }

    /**
     * Adds the provider's own form of the turn.
     *
     * @param json any JSON value
     * @return the reply
     */
    public ModelReply raw(String json) {
        return new ModelReply(calls, outputJson, stopped, detail, Optional.of(json));
    }

    static ModelReply read(String json) {
        var reply = Json.members(json);
        return new ModelReply(
                Json.items(reply.get("calls")).stream()
                        .map(Json::members)
                        .map(call -> new ToolCall(
                                Json.text(call.get("id")), Json.text(call.get("tool")), call.get("arguments")))
                        .toList(),
                present(reply.get("output")),
                Optional.ofNullable(StopReason.read(reply.get("stopped"))),
                Json.text(reply.get("detail")),
                present(reply.get("raw")));
    }

    /** Writes the canonical form. The core brings what the model wrote into it. */
    String write(UnaryOperator<byte[]> core) {
        if (stopped.isPresent()) {
            // The run ends here, so nobody gets the provider's form again.
            return stop(stopped.get(), detail);
        }
        try {
            var plan = new Plan("agent", core, "{}");
            plan.send("replied", Json.object("reply", Json.object(
                    "calls", Json.array(calls.stream().map(ModelReply::write).toArray(String[]::new)),
                    "detail", Json.quote(detail),
                    "output", Json.valid(outputJson.orElse("null")),
                    "raw", Json.valid(rawJson.orElse("null")))));
            plan.send("state", "{}");
            String exchange = Json.items(plan.fields().get("history")).getFirst();
            return Json.members(exchange).get("reply");
        } catch (IllegalArgumentException | Plan.Refused malformed) {
            return stop(StopReason.SCHEMA, "the reply has invalid JSON");
        }
    }

    /** Writes every field in the spelling it has. {@link #write} is for a reply that the runtime keeps. */
    String json() {
        return Json.object(
                "calls", Json.array(calls.stream().map(ModelReply::write).toArray(String[]::new)),
                "detail", Json.quote(detail),
                "output", Json.valid(outputJson.orElse("null")),
                "raw", Json.valid(rawJson.orElse("null")),
                "stopped", stopped.map(StopReason::json).orElse("null"));
    }

    private static String write(ToolCall call) {
        return Json.object(
                "arguments", Json.valid(call.argumentsJson()),
                "id", Json.quote(call.id()),
                "tool", Json.quote(call.tool()));
    }

    private static String stop(StopReason reason, String detail) {
        return Json.object(
                "calls", "[]", "detail", Json.quote(detail), "output", "null", "raw", "null", "stopped", reason.json());
    }

    private static Optional<String> present(String json) {
        return json.equals("null") ? Optional.empty() : Optional.of(json);
    }
}
