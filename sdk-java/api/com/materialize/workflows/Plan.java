package com.materialize.workflows;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.function.UnaryOperator;

/**
 * One loop, saga, agent or model step as the core plans it. The core keeps nothing between two events, so this
 * holds the state that it returned and passes it back unread. Every value is canonical JSON text.
 */
final class Plan {
    /** The core refused an event. The plan is still where it was before. */
    static final class Refused extends RuntimeException {
        private static final long serialVersionUID = 1L;

        Refused(String message) {
            super(message);
        }
    }

    private final String machine;
    private final UnaryOperator<byte[]> core;
    private String state = "null";
    private String next = "null";

    /** Starts a plan. */
    Plan(String machine, UnaryOperator<byte[]> core, String start) {
        this(machine, core, "start", start);
    }

    /** Some operations return a result in one step and need no start event. */
    Plan(String machine, UnaryOperator<byte[]> core, String event, String body) {
        this.machine = Json.quote(machine);
        this.core = core;
        send(event, body);
    }

    /** Sends one event and returns what to do next. */
    String send(String event, String body) {
        String request = Json.object("machine", machine, "state", state, "event", Json.object(event, body));
        byte[] reply = core.apply(request.getBytes(StandardCharsets.UTF_8));
        var answer = Json.members(new String(reply, StandardCharsets.UTF_8));
        String error = answer.get("error");
        if (error != null) {
            throw new Refused(Json.text(error));
        }
        state = answer.get("state");
        next = answer.get("next");
        return next;
    }

    /** The name of the step to do next. */
    String kind() {
        return step().getKey();
    }

    /** The fields of that step. */
    Map<String, String> fields() {
        return Json.members(step().getValue());
    }

    private Map.Entry<String, String> step() {
        return Json.members(next).entrySet().iterator().next();
    }
}
