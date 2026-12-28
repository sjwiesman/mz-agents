package com.materialize.workflows;

import java.util.Optional;
import java.util.function.Supplier;

/**
 * What a read found, from {@link ReadContext#read(View, String)}. Choose what to do without a row.
 *
 * {@snippet :
 * Terms terms = ctx.read(CUSTOMERS, order.customer()).orElseWait();
 * Optional<Discount> discount = ctx.read(DISCOUNTS, order.customer()).toOptional();
 * }
 *
 * <p>The row is read at once, and the function runs again when it changes or appears. That is so whatever
 * the handler does with the lookup.
 *
 * @param <R> the type of the row or the result
 */
public final class Lookup<R> {
    private final R value;
    private final Supplier<R> required;

    private Lookup(R value, Supplier<R> required) {
        this.value = value;
        this.required = required;
    }

    /** A row, or a result that can be null. */
    static <R> Lookup<R> found(R value) {
        return new Lookup<>(value, null);
    }

    /** {@code required} asks for the row again and says that the handler needs it. */
    static <R> Lookup<R> missing(Supplier<R> required) {
        return new Lookup<>(null, required);
    }

    /**
     * Returns the row, or waits until there is one. Without a row the invocation ends here by unwinding the
     * handler, and the function runs again once there is one.
     *
     * <p>Waiting is no decision. What the workflow holds stays as it is, nothing is published or frozen, and
     * {@code mw.missing_rows} lists the key. To let go of something when a row is missing, use
     * {@link #toOptional} and return.
     *
     * @return the row, or null if it is a result that is null
     * @throws IllegalStateException if there is no row and the invocation that read it is not in control
     */
    public R orElseWait() {
        return required == null ? value : required.get();
    }

    /**
     * The row for a handler that can do without it. A result that is null is empty too. Only
     * {@link #orElseWait} can tell it from one that does not exist.
     *
     * @return the row, or empty if there is none or it is null
     */
    public Optional<R> toOptional() {
        return Optional.ofNullable(value);
    }

    @Override
    public String toString() {
        return required == null ? "Lookup[" + value + "]" : "Lookup.missing";
    }
}
