package com.materialize.workflows;

/** Reads the result that the function of an agent returns, which {@link Agents} writes. */
final class AgentRuns {
    /** A target that the model proposed. It stays JSON until a caller names the action, which has its type. */
    record Proposed(String action, String targetJson) {}

    private AgentRuns() {}

    /** Reads a run that has either an output or a reason why it stopped. */
    static <O> AgentRun<O> read(String json, Class<O> type) {
        var run = Json.members(json);
        String output = run.get("output");
        StopReason reason = StopReason.read(run.get("stopped"));
        // The output of an agent is a record, so null always means that there is none.
        if (output.equals("null") == (reason == null)) {
            throw new IllegalArgumentException("the run of an agent has either an output or a reason to stop");
        }
        if (reason != null) {
            return new AgentRun.Stopped<>(reason, Json.text(run.get("detail")));
        }
        var proposals = Json.items(run.get("proposals")).stream()
                .map(Json::members)
                .map(proposal -> new Proposed(Json.text(proposal.get("action")), proposal.get("target")))
                .toList();
        return new AgentRun.Answered<>(Json.read(output, type), proposals);
    }
}
