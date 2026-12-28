package com.materialize.workflows;

import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * What a read found, from {@link ReadContext#read(View, String)}. It has the methods of an {@link Optional},
 * and {@link #orElseWait} for a row that the handler cannot do without.
 *
 * {@snippet :
 * Terms terms = ctx.read(CUSTOMERS, order.customer()).orElseWait();
 * Optional<Discount> discount = ctx.read(DISCOUNTS, order.customer()).toOptional();
 * }
 *
 * <p>The row is read at once, and the function runs again when it changes or appears. That is so whatever
 * the handler does with the lookup.
 *
 * <p>A result that is null exists. Only {@code orElseWait} can tell it from one that does not. To the other
 * methods both are empty.
 *
 * @param <R> the type of the row or the result
 */
public final class Lookup<R> {
    private final boolean exists;
    private final R value;
    private final Supplier<R> required;

    /** {@code required} asks for the row again and says that the handler needs it. */
    Lookup(boolean exists, R value, Supplier<R> required) {
        this.exists = exists;
        this.value = value;
        this.required = required;
    }

    /**
     * Returns the row, or waits until there is one. Without a row the invocation ends here by unwinding the
     * handler, and the function runs again once there is one.
     *
     * <p>Waiting is no decision. What the workflow holds stays as it is, nothing is published or frozen, and
     * {@code mw.missing_rows} lists the key. To let go of something when a row is missing, use another
     * method and return.
     *
     * @return the row, or null if it is a result that is null
     * @throws IllegalStateException if there is no row and the invocation that read it is not in control
     */
    public R orElseWait() {
        return exists ? value : required.get();
    }

    /**
     * Whether there is a row.
     *
     * @return whether there is one, and it is not null
     */
    public boolean isPresent() {
        return value != null;
    }

    /**
     * Whether there is no row.
     *
     * @return whether there is none, or it is null
     */
    public boolean isEmpty() {
        return value == null;
    }

    /**
     * Passes on the row if there is one.
     *
     * @param action what to do with it
     */
    public void ifPresent(Consumer<? super R> action) {
        toOptional().ifPresent(action);
    }

    /**
     * Looks up a part of the row. {@link #orElseWait} still waits for the row, and returns the same part.
     *
     * @param mapper takes the row, and is not called without one
     * @param <T> the type of the part
     * @return the part, which is empty if there is no row or the mapper returns null
     */
    public <T> Lookup<T> map(Function<? super R, ? extends T> mapper) {
        Objects.requireNonNull(mapper);
        Function<R, T> part = row -> row == null ? null : mapper.apply(row);
        return new Lookup<>(exists, part.apply(value), () -> part.apply(required.get()));
    }

    /**
     * Returns the row or a default.
     *
     * @param other what to return without a row
     * @return the row, or the default
     */
    public R orElse(R other) {
        return value == null ? other : value;
    }

    /**
     * Returns the row or computes a default.
     *
     * @param supplier what to call without a row
     * @return the row, or what the supplier returns
     */
    public R orElseGet(Supplier<? extends R> supplier) {
        return value == null ? supplier.get() : value;
    }

    /**
     * Returns the row and fails without one. That is a failure of the function, which somebody has to look
     * at. To wait for the row, use {@link #orElseWait}.
     *
     * @return the row
     * @throws NoSuchElementException if there is none
     */
    public R orElseThrow() {
        return toOptional().orElseThrow();
    }

    /**
     * Returns the row or throws.
     *
     * @param supplier makes what to throw without a row
     * @param <X> what it makes
     * @return the row
     * @throws X if there is none
     */
    public <X extends Throwable> R orElseThrow(Supplier<? extends X> supplier) throws X {
        return toOptional().orElseThrow(supplier);
    }

    /**
     * Returns the row as an ordinary optional, which can be stored or passed on.
     *
     * @return the row, or empty if there is none or it is null
     */
    public Optional<R> toOptional() {
        return Optional.ofNullable(value);
    }

    @Override
    public String toString() {
        return exists ? "Lookup[" + value + "]" : "Lookup.empty";
    }
}
