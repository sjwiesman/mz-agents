package com.materialize.workflows;

import java.util.List;

/**
 * Says what one request needs before it can go ahead. All its rules pass together or the request waits.
 *
 * <p>A policy is a pure function of the target. It sees no balance, because the runtime fills those in
 * when it decides. It can name only the pools that the action lists.
 *
 * @param <T> the target of the action
 */
@FunctionalInterface
public interface Policy<T> {
    /**
     * Returns the rules of one request.
     *
     * @param target the target of the request
     * @return the rules, which can be empty
     */
    List<Rule> rules(T target);
}
