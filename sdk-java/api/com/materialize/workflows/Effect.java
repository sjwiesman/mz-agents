package com.materialize.workflows;

/**
 * A request for an action. It belongs to one invocation, so do not store it or pass it to another
 * thread.
 *
 * @param <R> the receipt
 */
public interface Effect<R> {
    /**
     * Returns the receipt. If it is not there yet, the invocation ends here and the handler later runs
     * again from the top.
     *
     * @return the receipt
     * @throws EffectRefusedException if the request was refused and nothing happened. Catch it to do
     *     something else
     * @throws EffectUnknownException if nobody knows whether it happened. Let it propagate, and the
     *     workflow pauses until somebody finds out
     */
    R await() throws EffectRefusedException, EffectUnknownException;
}
