package com.materialize.workflows;

import java.util.List;

/**
 * How a run of an {@link Agent} ended. A {@code switch} over the two outcomes needs no default.
 *
 * {@snippet :
 * return switch (ctx.run(ADVISOR, order, "Advise on order " + order.id())) {
 *     case AgentRun.Answered<Advice> answered -> {
 *         for (Upgrade upgrade : answered.proposed(UPGRADE)) {
 *             ctx.commit(UPGRADE, upgrade);
 *         }
 *         yield answered.output().text();
 *     }
 *     case AgentRun.Stopped<Advice>(var reason, var detail) -> "needs a person: " + reason;
 * };
 * }
 *
 * <p>What the tools committed or held stands either way. An agent over a view publishes its run as the
 * result of the row.
 *
 * @param <O> the final answer
 */
public sealed interface AgentRun<O> {
    /**
     * The model gave its final answer. Only such a run has proposals.
     *
     * @param <O> the final answer
     */
    final class Answered<O> implements AgentRun<O> {
        private final O output;
        private final List<AgentRuns.Proposed> proposals;

        Answered(O output, List<AgentRuns.Proposed> proposals) {
            this.output = output;
            this.proposals = List.copyOf(proposals);
        }

        /**
         * The final answer.
         *
         * @return the answer, which is never null
         */
        public O output() {
            return output;
        }

        /**
         * The targets that the model proposed for an action. Check them, and commit the ones to carry out. A
         * later proposal for the same key replaces an earlier one.
         *
         * @param action the action of a {@linkplain Tool#proposing proposing} tool
         * @param <T> the target
         * @return the targets, or an empty list if the model proposed none for this action
         * @throws IllegalArgumentException if a target does not have the type of the action
         */
        public <T> List<T> proposed(Action<T, ?> action) {
            return proposals.stream()
                    .filter(proposal -> proposal.action().equals(action.name()))
                    .map(proposal -> Json.read(proposal.targetJson(), action.target()))
                    .toList();
        }
    }

    /**
     * The run ended without an answer. What the model proposed before that is dropped.
     *
     * @param reason why there is no answer
     * @param detail more about it, for people. It can be empty
     * @param <O> the answer that the run did not reach
     */
    record Stopped<O>(StopReason reason, String detail) implements AgentRun<O> {}
}
