package com.materialize.workflows;

/**
 * Runs the two functions that the core writes for a loop. {@code NAME} runs one step, and
 * {@code NAME$range} runs a stretch of them. Both return whether the loop stopped, the next position and
 * the state there. State and input travel as text that only the steps read.
 */
final class Loops {
    private Loops() {}

    static String range(String loop) {
        return loop + "$range";
    }

    /** Runs a whole loop and returns its last state as JSON. */
    static String run(Host host, String loop, String state, String input) {
        String reached = walk(host, loop, Json.object("state", Json.quote(state), "inputs", Json.quote(input)));
        return Json.text(Json.items(reached).get(2));
    }

    /** The function {@code NAME}. */
    static <S, I> String step(Host host, Loop<S, I> loop, LoopHandler<S, I> handler, String arguments)
            throws EffectUnknownException {
        var given = Json.items(arguments);
        long position = Json.read(given.get(0), long.class);
        S state = Json.read(Json.text(given.get(1)), loop.state());
        I input = Json.read(Json.text(given.get(2)), loop.input());
        Iteration<S> end = handler.step(host, position, state, input);
        return reached(end instanceof Iteration.Stop<S>, position, Json.write(end.state(), loop.state()));
    }

    /** What the step at a position returns. */
    static String reached(boolean stopped, long position, String state) {
        return Json.array(String.valueOf(stopped), String.valueOf(position + 1), Json.quote(state));
    }

    /** The function {@code NAME$range}. */
    static String range(Host host, String loop, String arguments) {
        var given = Json.items(arguments);
        return walk(host, loop, Json.object(
                "first", given.get(0), "width", given.get(1), "state", given.get(2), "inputs", given.get(3)));
    }

    private static String walk(Host host, String loop, String start) {
        Plan plan = host.plan("loop", start);
        while (true) {
            var part = plan.fields();
            String found;
            switch (plan.kind()) {
                case "step" ->
                    found = host.invoke(loop, Json.array(part.get("position"), part.get("state"), part.get("inputs")));
                case "range" ->
                    found = host.invoke(
                            range(loop),
                            Json.array(part.get("first"), part.get("width"), part.get("state"), part.get("inputs")));
                case "reached" -> {
                    return Json.array(part.get("stopped"), part.get("position"), part.get("state"));
                }
                default -> throw new IllegalStateException("the core planned an unknown step: " + plan.kind());
            }
            var end = Json.items(found);
            plan.send(
                    "resume",
                    Json.object(
                            "reached",
                            Json.object("stopped", end.get(0), "position", end.get(1), "state", end.get(2))));
        }
    }
}
