package com.materialize.workflows;

import java.util.Optional;

/**
 * A request for an action, or a question to an {@link Observable}. It belongs to one invocation, so do not
 * store it or pass it to another thread. Only a {@link WorkflowContext} makes one.
 *
 * @param <R> the receipt or the answer
 */
public sealed interface Effect<R> permits Session.Requested {
    /**
     * Returns the receipt or the answer. If it is not there yet, the invocation ends here and the handler
     * later runs again from the top. Awaiting it again gives the same outcome.
     *
     * @return the receipt or the answer, which is null only if its type is {@code Void} or {@code Object}
     * @throws EffectRefusedException if the request was refused and nothing happened. Catch it to do
     *     something else. For an observation it is an {@link ObservationFailedException}
     * @throws EffectUnknownException if nobody knows whether it happened. Let it propagate, and the
     *     workflow pauses until somebody finds out
     * @throws IllegalStateException if this is not the thread that runs the handler
     */
    R await() throws EffectRefusedException, EffectUnknownException;

    /**
     * Shows how the request ended, without waiting for it and without an exception. Use it once a wait for
     * several requests has failed.
     *
     * {@snippet :
     * try {
     *     ctx.awaitAll(outbound, inbound);
     *     return "booked";
     * } catch (EffectRefusedException refused) {
     *     return outbound.outcome().orElseThrow() instanceof Effect.Returned<String> ? "one way" : "none";
     * }
     * }
     *
     * <p>It does not replace {@link #await}. Only that lets an unknown outcome pause the workflow.
     *
     * @return the outcome, or empty if this invocation has not waited for it
     * @throws IllegalStateException if this is not the thread that runs the handler
     */
    Optional<Outcome<R>> outcome();

    /**
     * How a request ended, from {@link Effect#outcome}.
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
