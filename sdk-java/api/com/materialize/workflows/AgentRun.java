package com.materialize.workflows;

import java.util.List;
import java.util.Optional;

/**
 * How a run of an {@link Agent} ended. It has an answer or a reason why there is none.
 *
 * {@snippet :
 * var run = ctx.run(ADVISOR, order, "Advise on order " + order.id());
 * if (run.output().isEmpty()) {
 *     return "needs a person";
 * }
 * for (Upgrade upgrade : run.proposed(UPGRADE)) {
 *     ctx.commit(UPGRADE, upgrade);
 * }
 * }
 *
 * <p>What the tools committed or held stands either way. An agent over a view publishes its run as the
 * result of the row.
 *
 * @param <O> the final answer
 */
public final class AgentRun<O> {
    private record Proposed(String action, String target) {}

    private final Optional<O> output;
    private final Optional<StopReason> stopped;
    private final String detail;
    private final List<Proposed> proposals;

    private AgentRun(
            Optional<O> output, Optional<StopReason> stopped, String detail, List<Proposed> proposals) {
        this.output = output;
        this.stopped = stopped;
        this.detail = detail;
        this.proposals = proposals;
    }

    /** Reads the canonical result of the function of an agent. */
    static <O> AgentRun<O> read(String json, Class<O> type) {
        var run = Json.members(json);
        String output = run.get("output");
        return new AgentRun<>(
                output.equals("null") ? Optional.empty() : Optional.of(Json.read(output, type)),
                Optional.ofNullable(StopReason.read(run.get("stopped"))),
                Json.text(run.get("detail")),
                Json.items(run.get("proposals")).stream()
                        .map(Json::members)
                        .map(proposal -> new Proposed(Json.text(proposal.get("action")), proposal.get("target")))
                        .toList());
    }

    /**
     * The final answer.
     *
     * @return the answer, or empty if the run stopped
     */
    public Optional<O> output() {
        return output;
    }

    /**
     * Why there is no answer.
     *
     * @return the reason, or empty if there is an answer
     */
    public Optional<StopReason> stopped() {
        return stopped;
    }

    /**
     * More about why the run stopped, for people.
     *
     * @return the detail, which can be empty
     */
    public String detail() {
        return detail;
    }

    /**
     * The targets that the model proposed for an action. Check them, and commit the ones to carry out. A
     * later proposal for the same key replaces an earlier one.
     *
     * @param action the action of a {@linkplain Tool#proposing proposing} tool
     * @param <T> the target
     * @return the targets, or none if the run stopped
     */
    public <T> List<T> proposed(Action<T, ?> action) {
        if (stopped.isPresent()) {
            return List.of();
        }
        return proposals.stream()
                .filter(proposal -> proposal.action().equals(action.name()))
                .map(proposal -> Json.read(proposal.target(), action.target()))
                .toList();
    }
}
