package com.materialize.workflows;

import java.util.List;
import java.util.TreeMap;

/**
 * A workflow that reverses its earlier steps if a later one is refused.
 *
 * {@snippet :
 * static final Saga<Order, String> SELL =
 *         Saga.builder("sell", ORDERS, String.class).commits(RESERVE, CHARGE).build();
 * }
 *
 * <p>Every action is {@linkplain Action.Builder#compensable() compensable},
 * {@linkplain Action.Builder#undoable() undoable} or an {@linkplain Action#allocation allocation}. Other
 * functions read the result as a {@link SagaResult}. The published JSON has a {@code status}:
 *
 * <ul>
 *   <li>{@code succeeded}, with the {@code value} that the handler returned.
 *   <li>{@code compensated}, with the {@code failed_action} and the {@code reason}. Every earlier step is
 *       reversed.
 *   <li>{@code blocked}, if a reversal was refused too. {@code compensation} names its action. That step
 *       and the ones before it stay in place until somebody finishes the work.
 * </ul>
 *
 * @param <I> the row that starts it
 * @param <O> the result if every step goes through
 */
public final class Saga<I, O> implements ReadSource {
    private final String name;
    private final View<I> over;
    private final Class<O> output;
    private final ValueType outputType;
    private final List<Action<?, ?>> actions;

    private Saga(Builder<I, O> from) {
        name = from.name;
        over = from.over;
        if (over == null) {
            throw new IllegalArgumentException(this + ": a view is required. Is a constant used before it is set?");
        }
        output = from.output;
        outputType = ValueType.of(this + ": output", output);
        actions = List.copyOf(from.actions.values());
        if (actions.isEmpty()) {
            throw new IllegalArgumentException(this + ": list at least one action in commits");
        }
        for (Action<?, ?> action : actions) {
            if (action.appliedBy() != null) {
                throw new IllegalArgumentException(this + ": " + action.appliedBy() + " uses up what " + action
                        + " sets aside, so a saga cannot give it back");
            }
            if (!action.isCompensable() && !action.isUndoable()) {
                throw new IllegalArgumentException(this + ": declare " + action + " as compensable or undoable");
            }
        }
    }

    /**
     * Starts a definition.
     *
     * @param name the portable name, which no workflow or compute of the application shares
     * @param over the view whose rows start it
     * @param output a public record or a scalar
     * @param <I> the row that starts it
     * @param <O> the result if every step goes through
     * @return a builder
     */
    public static <I, O> Builder<I, O> builder(String name, View<I> over, Class<O> output) {
        return new Builder<>(name, over, output);
    }

    @Override
    public String name() {
        return name;
    }

    View<I> over() {
        return over;
    }

    Class<O> output() {
        return output;
    }

    ValueType outputType() {
        return outputType;
    }

    List<Action<?, ?>> actions() {
        return actions;
    }

    @Override
    public String toString() {
        return "saga " + name;
    }

    /**
     * Collects the actions of a saga.
     *
     * @param <I> the row that starts it
     * @param <O> the result if every step goes through
     */
    public static final class Builder<I, O> {
        private final String name;
        private final View<I> over;
        private final Class<O> output;
        private final TreeMap<String, Action<?, ?>> actions = new TreeMap<>(Checks.CODE_POINTS);

        private Builder(String name, View<I> over, Class<O> output) {
            this.name = Checks.name("saga", name);
            this.over = over;
            this.output = output;
        }

        /**
         * Grants requests for these actions, and their reversal. If an action is both compensable and
         * undoable, its compensation reverses it. The runtime gives back an allocation itself.
         *
         * @param actions what the handler passes to {@link SagaContext#commit}. An allocation among them has
         *     no {@linkplain Action.AllocationBuilder#appliedBy action that uses it up}
         * @return this builder
         */
        public Builder<I, O> commits(Action<?, ?>... actions) {
            for (Action<?, ?> action : actions) {
                Checks.add("saga " + name, this.actions, action);
            }
            return this;
        }

        /**
         * Checks the actions.
         *
         * @return the definition, which later changes to this builder do not affect
         * @throws IllegalArgumentException if a type has no portable form or an action cannot be reversed
         */
        public Saga<I, O> build() {
            return new Saga<>(this);
        }
    }
}
