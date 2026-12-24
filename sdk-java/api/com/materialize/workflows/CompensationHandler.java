package com.materialize.workflows;

/**
 * Code that reverses an action which a {@link Saga} carried out.
 *
 * @param <R> the receipt of that action
 */
@FunctionalInterface
public interface CompensationHandler<R> {
    /**
     * Reverses the change. The rules of {@link ActionHandler#handle} apply: throw
     * {@link EffectRefusedException} only if it cannot be reversed, and let any other exception propagate.
     *
     * @param request identifies the reversal. Its id differs from that of the action, and its key is the same
     * @param receipt what the action returned
     * @throws Exception if the change is not reversed
     */
    void handle(ActionContext request, R receipt) throws Exception;
}
