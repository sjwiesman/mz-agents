package com.materialize.workflows;

import java.util.Objects;
import java.util.OptionalLong;

/**
 * What a handler returned and how much of a {@link Pool} the call used. The usage replaces the estimate
 * that its rules took.
 *
 * {@snippet :
 * app.bind(COMPLETE).handleMeasured(prompt -> {
 *     var reply = service.complete(prompt);
 *     return new Measured<>(reply.text(), reply.tokens());
 * });
 * }
 *
 * <p>Callers get only the value. The core checks the usage, which is from 0 to 10^15 and not more than the
 * estimate. After an invalid usage the outcome of an action is unknown, and an observable or model stops
 * the worker.
 *
 * @param value what a handler without a measurement would return
 * @param units the usage. Zero gives the whole estimate back. If it is empty, the estimate stays spent
 * @param <R> the receipt, answer or reply
 */
public record Measured<R>(R value, OptionalLong units) {
    /** Checks that the usage is not null. */
    public Measured {
        Objects.requireNonNull(units, "units");
    }

    /**
     * Reports a usage.
     *
     * @param value what a handler without a measurement would return
     * @param units the usage
     */
    public Measured(R value, long units) {
        this(value, OptionalLong.of(units));
    }

    /**
     * Reports no usage, for a call whose service did not say.
     *
     * @param value what a handler without a measurement would return
     * @param <R> the receipt, answer or reply
     * @return the value without a usage
     */
    public static <R> Measured<R> unreported(R value) {
        return new Measured<>(value, OptionalLong.empty());
    }
}
