package com.materialize.workflows;

import java.util.Optional;

/**
 * What every handler that computes a result can do. A decision gets only this, and a workflow or compute
 * gets a {@link WorkflowContext}, which adds calls, actions and time.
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
}
