package com.materialize.workflows;

/**
 * A request for an action, or a question to an {@link Observable}. It belongs to one invocation, so do not
 * store it or pass it to another thread.
 *
 * @param <R> the receipt or the answer
 */
public interface Effect<R> {
    /**
     * Returns the receipt or the answer. If it is not there yet, the invocation ends here and the handler
     * later runs again from the top. Awaiting it again gives the same outcome.
     *
     * @return the receipt or the answer, which is null only if its type is {@code Void} or {@code Object}
     * @throws EffectRefusedException if the request was refused and nothing happened. Catch it to do
     *     something else. For an observation it is an {@link ObservationFailedException}
     * @throws EffectUnknownException if nobody knows whether it happened. Let it propagate, and the
     *     workflow pauses until somebody finds out
     */
    R await() throws EffectRefusedException, EffectUnknownException;

    /**
     * How a request ended, from {@link WorkflowContext#outcome}.
     *
     * @param <R> the receipt or the answer
     */
    sealed interface Outcome<R> {}

    /**
     * The request went through.
     *
     * @param result the receipt or the answer, which is null only if its type is {@code Void} or
     *     {@code Object}
     * @param <R> the receipt or the answer
     */
    record Returned<R>(R result) implements Outcome<R> {}

    /**
     * The request was refused and nothing happened, or an observation has no answer.
     *
     * @param reason why
     * @param <R> the receipt or the answer
     */
    record Refused<R>(String reason) implements Outcome<R> {}

    /**
     * Nobody knows whether the request happened.
     *
     * @param reason what is known so far
     * @param <R> the receipt or the answer
     */
    record Unknown<R>(String reason) implements Outcome<R> {}
}
