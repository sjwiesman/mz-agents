package com.materialize.workflows;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * A model that plays fixed answers, to test an agent without a provider.
 *
 * {@snippet :
 * var model = Scripted.of(
 *         Scripted.call("hold_dock", Map.of("dock", "A")),
 *         Scripted.answer(new Booking("A")));
 * }
 *
 * <p>Only the answers of the model are fixed. The agent, its tools and its rules are real.
 */
public final class Scripted implements ModelAdapter {
    private final MeasuredModelHandler script;
    private final List<ModelRequest> requests = new CopyOnWriteArrayList<>();

    private Scripted(MeasuredModelHandler script) {
        this.script = script;
    }

    /**
     * Plays one reply for each turn of a run. Every run gets the same ones.
     *
     * @param replies the reply for the first turn, the second and so on
     * @return the model
     */
    public static Scripted of(ModelReply... replies) {
        var turns = List.of(replies);
        return of(request -> {
            int turn = request.history().size();
            if (turn >= turns.size()) {
                throw new IllegalStateException("the script has no reply for turn " + (turn + 1));
            }
            return turns.get(turn);
        });
    }

    /**
     * Plays what a function returns, for replies that depend on the row or on what a tool said. It reports no
     * usage, so a token budget keeps the whole estimate.
     *
     * @param script returns the reply to a request
     * @return the model
     */
    public static Scripted of(ModelHandler script) {
        return measured(request -> Measured.unreported(script.reply(request)));
    }

    /**
     * Plays what a function returns, with a usage.
     *
     * @param script returns the reply to a request and the tokens it used
     * @return the model
     */
    public static Scripted measured(MeasuredModelHandler script) {
        return new Scripted(script);
    }

    /**
     * A turn that calls one tool. For several calls in one turn, use {@link ModelReply#calls}.
     *
     * @param tool the name of the tool
     * @param arguments a record or a map with the arguments
     * @return the reply
     */
    public static ModelReply call(String tool, Object arguments) {
        return ModelReply.calls(new ModelReply.ToolCall("call-0", tool, Json.write(arguments, Object.class)));
    }

    /**
     * A turn that ends the run with an output.
     *
     * @param output a record or a map with the output of the agent
     * @return the reply
     */
    public static ModelReply answer(Object output) {
        return ModelReply.answer(Json.write(output, Object.class));
    }

    /**
     * What the model was asked so far.
     *
     * @return every request, the oldest first
     */
    public List<ModelRequest> requests() {
        return List.copyOf(requests);
    }

    @Override
    public String version() {
        // A script has no settings, so every script has the same version.
        return "scripted";
    }

    @Override
    public Measured<ModelReply> reply(ModelRequest request) throws Exception {
        requests.add(request);
        return script.reply(request);
    }
}
