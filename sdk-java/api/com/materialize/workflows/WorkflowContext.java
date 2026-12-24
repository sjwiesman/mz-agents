package com.materialize.workflows;

import java.util.Optional;

/**
 * What a workflow or compute can do. The host of a worker supplies it for one invocation.
 *
 * <p><b>The handler can run again from the top at any time</b>, for example when a receipt arrives or a
 * row it read changes. Keep it deterministic. Do not use the clock, random numbers, files or the network
 * in it. All I/O belongs in the handler of an action.
 *
 * <p>An operation that has to wait can end the invocation by unwinding the handler. Code in
 * {@code finally} runs then, so it must not depend on the handler having finished. Do not catch
 * {@code Throwable}.
 */
public interface WorkflowContext {
    /**
     * Reads a row as it was when this invocation was assigned. The function runs again if it changes.
     *
     * @param view a view that the definition lists in reads
     * @param key the key of the row
     * @param <R> the type of the row
     * @return the row, or empty if there is none
     */
    <R> Optional<R> read(View<R> view, String key);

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
     * Asks for an action once, for good. A repeat of the same request, also from a later run of this
     * handler, is the same request.
     *
     * <p>This only declares the request, and a worker calls the service separately. To make independent
     * requests at once, commit all of them before awaiting any.
     *
     * @param action an action that the definition lists in commits
     * @param target what to do
     * @param <T> the target
     * @param <R> the receipt
     * @return a handle for the receipt
     */
    <T, R> Effect<R> commit(Action<T, R> action, T target);
}
