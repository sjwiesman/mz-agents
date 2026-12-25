package com.materialize.workflows;

import java.util.List;

/**
 * Says what one request or decision needs before it can go ahead. All its rules pass together. If the units
 * of a take do not fit, a provider call waits. A decision publishes its other result, or waits if its
 * definition says so. {@link Rule#require} always refuses and {@link Rule#waitFor} always waits.
 *
 * <p>A policy is a pure function of the target or row. It sees no live value, because the runtime fills
 * those in when it decides. It can name only the pools, counters and views that the definition lists.
 *
 * @param <T> the target of the action or the row of the decision
 */
@FunctionalInterface
public interface Policy<T> {
    /**
     * Returns the rules of one request or decision.
     *
     * @param target the target of the request or the row to decide
     * @return the rules, which can be empty
     */
    List<? extends Rule> rules(T target);
}
