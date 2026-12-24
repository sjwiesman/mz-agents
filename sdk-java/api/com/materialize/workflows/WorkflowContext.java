package com.materialize.workflows;

import java.time.Instant;
import java.util.List;

/**
 * What a workflow or compute can do. The host of a worker supplies it for one invocation.
 *
 * <p><b>The handler can run again from the top at any time</b>, for example when a receipt arrives or a
 * row it read changes. Keep it deterministic. Do not use the system clock, random numbers, files or the
 * network in it. All I/O belongs in the handler of an action, and time comes from {@link #readAt}.
 *
 * <p>An operation that has to wait can end the invocation by unwinding the handler. Code in
 * {@code finally} runs then, so it must not depend on the handler having finished. Do not catch
 * {@code Throwable}.
 */
public interface WorkflowContext extends ReadContext {
    /**
     * Asks a compute for its current answer. An equal question shares the answer, so the compute may not
     * run at all.
     *
     * @param compute a compute that the definition lists in calls
     * @param input the question
     * @param <I> the input
     * @param <O> the answer
     * @return the answer
     */
    <I, O> O call(Compute<I, O> compute, I input);

    /**
     * Asks a compute once and keeps its first answer for this row. Later changes to what the compute read
     * do not reach the caller. Use {@link #call} to follow them.
     *
     * {@snippet :
     * long agreed = ctx.freeze(QUOTE, order);
     * }
     *
     * <p>The answer belongs to this exact input. To ask again, put a revision in the input.
     *
     * @param compute a compute that the definition lists in calls, and that commits no action
     * @param input the question
     * @param <I> the input
     * @param <O> the answer
     * @return the first answer
     * @throws IllegalStateException if the compute can commit an action
     */
    <I, O> O freeze(Compute<I, O> compute, I input);

    /**
     * Asks for an action once, for good. A repeat of the same request, also from a later run of this
     * handler, is the same request.
     *
     * <p>This only declares the request, and a worker calls the service separately. To make independent
     * requests at once, commit all of them and pass them to {@link #awaitAll}.
     *
     * @param action an action that the definition lists in commits
     * @param target what to do
     * @param <T> the target
     * @param <R> the receipt
     * @return a handle for the receipt
     */
    <T, R> Effect<R> commit(Action<T, R> action, T target);

    /**
     * Waits for several requests together. If a receipt is not there yet, the invocation ends here and the
     * handler later runs again from the top.
     *
     * {@snippet :
     * var first = ctx.commit(BOOK, outbound);
     * var second = ctx.commit(BOOK, inbound);
     * List<String> trucks = ctx.awaitAll(List.of(first, second));
     * }
     *
     * <p>The requests stay independent. If one is refused, the others still go ahead. Await each one
     * afterwards to see its own outcome. That also gives each receipt its own type if the actions differ.
     *
     * @param effects requests that this invocation has made
     * @param <R> the receipt
     * @return an unmodifiable list of the receipts, in the order of the requests
     * @throws EffectRefusedException if a request was refused. It says nothing about the other requests
     * @throws EffectUnknownException if nobody knows whether one of them happened. Let it propagate
     * @throws IllegalArgumentException if an effect is not from this invocation
     */
    <R> List<R> awaitAll(List<? extends Effect<? extends R>> effects)
            throws EffectRefusedException, EffectUnknownException;

    /**
     * Returns the time of this invocation. It is the same throughout the invocation, and a later one can
     * see a later time.
     *
     * <p>The passing of time alone does not run the handler again. Use {@link #sleepUntil} for that.
     *
     * @return the time in whole milliseconds
     */
    Instant readAt();

    /**
     * Goes on at a time. Until then the invocation ends here, and the handler later runs again from the
     * top. What it asked for before this call starts now.
     *
     * {@snippet :
     * ctx.sleepUntil(order.expiresAt());
     * ctx.commit(REMIND, order.id());
     * }
     *
     * <p>Take the time from the input or a row. A time computed from {@link #readAt} moves with every run,
     * so the handler would never get past it.
     *
     * @param time when to go on, rounded up to a whole millisecond. It returns at once if this has passed
     * @throws IllegalArgumentException if the time is out of range
     */
    void sleepUntil(Instant time);
}
