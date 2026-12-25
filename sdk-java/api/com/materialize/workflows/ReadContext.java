package com.materialize.workflows;

import java.util.Optional;

/**
 * What every handler that computes a result can do. A decision gets only this, and a workflow or compute
 * gets a {@link WorkflowContext}, which adds calls, actions, time and the results of workflows.
 *
 * <p><b>The handler can run again from the top at any time.</b> Keep it deterministic. Do not use the
 * clock, random numbers, files or the network in it.
 *
 * <p>An operation that has to wait can end the invocation by unwinding the handler. Code in
 * {@code finally} runs then, so it must not depend on the handler having finished. Do not catch
 * {@code Throwable}.
 */
public interface ReadContext {
    /**
     * Reads a row as it was when this invocation was assigned. The function runs again if it changes. A
     * decision that is final does not.
     *
     * @param view a view that the definition lists in reads
     * @param key the key of the row
     * @param <R> the type of the row
     * @return the row, or empty if there is none
     */
    <R> Optional<R> read(View<R> view, String key);

    /**
     * Reads what a decision decided about a row. The result stays when the row goes away.
     *
     * @param decision a decision that the definition lists in reads
     * @param key the key of the row that it decided
     * @param <R> the result
     * @return the result, or empty if it is not decided yet or the result is null
     * @throws IllegalArgumentException if the decision settles a {@link Page}. Use {@link #readItem} for that
     */
    <R> Optional<R> read(Decision<?, R> decision, String key);

    /**
     * Reads what a decision over a {@link Page} decided about one record.
     *
     * {@snippet :
     * boolean passed = ctx.readItem(SCREEN, order.id()).orElse(false);
     * }
     *
     * @param decision a decision that the definition lists in reads
     * @param key the key of the record, and not of the page
     * @param <R> the result for one record
     * @return the result, or empty if it is not decided yet or the result is null
     * @throws IllegalArgumentException if the decision settles whole rows. Use {@link #read(Decision, String)}
     */
    <R> Optional<R> readItem(Decision<?, R[]> decision, String key);
}
