package com.materialize.workflows;

/**
 * What the rules of a {@link Model} know about one call to it.
 *
 * <p>Take the bound as an estimate. A usage that the handler reports with {@link Measured} then replaces it.
 *
 * @param account who pays
 * @param agent the name of the agent
 * @param bound the most tokens that the call can use, which is far more than it usually does
 */
public record Turn(String account, String agent, long bound) {}
