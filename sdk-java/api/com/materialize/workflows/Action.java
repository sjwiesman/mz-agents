package com.materialize.workflows;

import java.time.Duration;

/**
 * A change to an outside service that a workflow can ask for.
 *
 * {@snippet :
 * public static final Action<Payment, PaymentReceipt> CHARGE =
 *         Action.builder("charge", Payment.class, PaymentReceipt.class)
 *                 .key(Key.field("invoiceId"))
 *                 .timeout(Duration.ofSeconds(10))
 *                 .build();
 * }
 *
 * <p>The definition says what a request means. The code that carries it out is bound in each
 * application with {@link Application.Builder#bind(Action)}.
 *
 * @param <T> the target, which says what to do
 * @param <R> the receipt, which says what was done
 */
public final class Action<T, R> implements Definition {
    private final String name;
    private final Class<T> target;
    private final Class<R> receipt;
    private final ValueType targetType;
    private final ValueType receiptType;
    private final Key key;
    private final long timeoutMillis;
    private final long lookupMillis;
    private final boolean compensable;
    private final boolean undoable;
    private final RuleSet rules;

    private Action(Builder<T, R> from) {
        name = from.name;
        target = from.target;
        receipt = from.receipt;
        targetType = ValueType.of(this + ": target", target);
        receiptType = ValueType.of(this + ": receipt", receipt);
        key = from.key;
        if (key == null) {
            throw new IllegalArgumentException(this + ": a key is required");
        }
        key.check(toString(), targetType);
        timeoutMillis = from.timeoutMillis;
        lookupMillis = from.lookupMillis;
        compensable = from.compensable;
        undoable = from.undoable;
        rules = from.rules.build();
    }

    /**
     * Starts a definition. A key is required.
     *
     * @param name the portable name
     * @param target a public record or a scalar with only what the request needs. If it is the whole row,
     *     an edit to a note makes it a different request
     * @param receipt a public record or a scalar
     * @param <T> the target
     * @param <R> the receipt
     * @return a builder
     */
    public static <T, R> Builder<T, R> builder(String name, Class<T> target, Class<R> receipt) {
        return new Builder<>(name, target, receipt);
    }

    @Override
    public String name() {
        return name;
    }

    Class<T> target() {
        return target;
    }

    Class<R> receipt() {
        return receipt;
    }

    ValueType targetType() {
        return targetType;
    }

    ValueType receiptType() {
        return receiptType;
    }

    Key key() {
        return key;
    }

    long timeoutMillis() {
        return timeoutMillis;
    }

    /** The wait before each lookup, or zero for an action without one. */
    long lookupMillis() {
        return lookupMillis;
    }

    /** Whether a saga can reverse it. */
    boolean isCompensable() {
        return compensable;
    }

    /** Whether a workflow can hold it and give it back. */
    boolean isUndoable() {
        return undoable;
    }

    RuleSet rules() {
        return rules;
    }

    @Override
    public String toString() {
        return "action " + name;
    }

    /**
     * Collects the options of an action.
     *
     * @param <T> the target
     * @param <R> the receipt
     */
    public static final class Builder<T, R> {
        private final String name;
        private final Class<T> target;
        private final Class<R> receipt;
        private final RuleSet.Builder rules;
        private Key key;
        private long timeoutMillis = 10_000;
        private long lookupMillis;
        private boolean compensable;
        private boolean undoable;

        private Builder(String name, Class<T> target, Class<R> receipt) {
            this.name = Checks.name("action", name);
            this.target = target;
            this.receipt = receipt;
            this.rules = new RuleSet.Builder("action " + name);
        }

        /**
         * Says which part of the target names the thing that changes.
         *
         * @param key the key, which every request for the same thing shares
         * @return this builder
         */
        public Builder<T, R> key(Key key) {
            this.key = key;
            return this;
        }

        /**
         * Limits one call to the service. The default is ten seconds. After it nobody knows whether the
         * change happened, so the outcome is unknown.
         *
         * @param timeout whole milliseconds
         * @return this builder
         */
        public Builder<T, R> timeout(Duration timeout) {
            timeoutMillis = Checks.milliseconds(where(), "the timeout", timeout);
            return this;
        }

        /**
         * Declares that the action can find out what became of an unknown request. Each application then
         * binds {@link Application.ActionBinding#lookup}.
         *
         * @param every how long to wait before each attempt, in whole milliseconds
         * @return this builder
         */
        public Builder<T, R> lookupEvery(Duration every) {
            lookupMillis = Checks.milliseconds(where(), "the lookup interval", every);
            return this;
        }

        /**
         * Declares that a {@link Saga} can reverse the action. Each application then binds
         * {@link Application.ActionBinding#compensate}.
         *
         * @return this builder
         */
        public Builder<T, R> compensable() {
            compensable = true;
            return this;
        }

        /**
         * Declares that a hold on the action can end. {@link WorkflowContext#maintain} needs it. Each
         * application then binds {@link Application.ActionBinding#undo}.
         *
         * @return this builder
         */
        public Builder<T, R> undoable() {
            undoable = true;
            return this;
        }

        /**
         * Declares that requests have rules. Each application then binds
         * {@link Application.ActionBinding#rules}, which can name only what is listed here. List nothing
         * for rules that only test constants. Calling this again adds to the list.
         *
         * @param sources each {@link Pool}, {@link Counter} and {@link View} that the rules read or change
         * @return this builder
         * @throws IllegalArgumentException if a source is null or shares its name with a different one
         */
        public Builder<T, R> limitedBy(RuleSource... sources) {
            rules.limitedBy(sources);
            return this;
        }

        /**
         * Says where a request stands in line while its rules make it wait. It needs
         * {@link #limitedBy limitedBy}. The default is {@link Place#onArrival}.
         *
         * @param place the place in line
         * @return this builder
         */
        public Builder<T, R> place(Place place) {
            rules.place(place);
            return this;
        }

        /**
         * Checks the options.
         *
         * @return the definition, which later changes to this builder do not affect
         * @throws IllegalArgumentException if a type has no portable form, the key does not fit or it has a
         *     place in line without limitedBy
         */
        public Action<T, R> build() {
            return new Action<>(this);
        }

        private String where() {
            return "action " + name;
        }
    }
}
