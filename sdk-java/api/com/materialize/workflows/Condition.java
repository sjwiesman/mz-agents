package com.materialize.workflows;

import java.util.Objects;

/**
 * A comparison of live amounts, as from {@link Amount#atMost(long)}. The runtime evaluates it when it
 * decides, so a policy cannot branch on it. Pass it to {@link Rule#require} or {@link Rule#waitFor}.
 *
 * @param excess the condition holds while this is at most zero
 */
public record Condition(Amount excess) {
    /** Checks that there is an amount. */
    public Condition {
        Objects.requireNonNull(excess, "a condition needs an amount");
    }
}
