package com.materialize.workflows;

/**
 * The code of a decision. It only reads, so no checked exception can leave it. See {@link ReadContext} for
 * what must hold when it runs again.
 *
 * @param <I> the row to decide
 * @param <O> the result
 */
@FunctionalInterface
public interface DecisionHandler<I, O> {
    /**
     * Proposes a result, which becomes final once the rules pass and a reviewer accepts.
     *
     * @param ctx everything the handler can use
     * @param input the row
     * @return the proposal
     */
    Proposal<O> decide(ReadContext ctx, I input);
}
