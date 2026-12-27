package com.materialize.workflows;

import java.time.Duration;

/**
 * A change that a workflow can ask for. An outside service makes it, or the runtime does if it is an
 * {@linkplain #allocation(String, Class) allocation}.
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
    private final boolean idempotent;
    private final boolean compensable;
    private final boolean undoable;
    private final boolean updatable;
    private final boolean allocation;
    private final Action<T, ?> appliedBy;
    private final RuleSet rules;

    private Action(Builder<T, R> from) {
        name = from.name;
        target = from.target;
        receipt = from.receipt;
        targetType = ValueType.of(this + ": target", target);
        receiptType = ValueType.of(this + ": receipt", receipt);
        key = checked("action " + name, from.key, targetType);
        timeoutMillis = from.timeoutMillis;
        lookupMillis = from.lookupMillis;
        idempotent = from.idempotent;
        if (idempotent && lookupMillis > 0) {
            throw new IllegalArgumentException(this + ": an idempotent action is sent again, so it needs no lookup");
        }
        compensable = from.compensable;
        undoable = from.undoable;
        updatable = from.updatable;
        allocation = false;
        appliedBy = null;
        rules = from.rules.build();
    }

    /** The receipt of an allocation is its target, so both classes are the same. */
    private Action(AllocationBuilder<T> from, Class<R> receipt) {
        name = from.name;
        target = from.target;
        this.receipt = receipt;
        targetType = ValueType.of(this + ": target", target);
        receiptType = targetType;
        appliedBy = from.appliedBy;
        if (appliedBy != null && from.key != null) {
            throw new IllegalArgumentException(this + ": it has the key of " + appliedBy + ", so leave out its own");
        }
        key = checked("action " + name, appliedBy == null ? from.key : appliedBy.key, targetType);
        timeoutMillis = 0;
        lookupMillis = 0;
        idempotent = false;
        compensable = false;
        undoable = true;
        updatable = false;
        allocation = true;
        rules = from.rules.build();
    }

    private static Key checked(String where, Key key, ValueType target) {
        if (key == null) {
            throw new IllegalArgumentException(where + ": a key is required");
        }
        key.check(where, target);
        return key;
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

    /**
     * Starts the definition of something that the runtime sets aside itself, such as stock, a seat or credit.
     * Use it when nothing outside has to change.
     *
     * {@snippet :
     * static final Action<Cart, Cart> RESERVE = Action.allocation("reserve", Cart.class)
     *         .key(Key.field("id"))
     *         .limitedBy(STOCK, CREDIT)
     *         .build();
     * }
     *
     * <p>Its rules say what it takes. All of that is taken together, or nothing is. A workflow holds it with
     * {@link WorkflowContext#maintain} or keeps it with {@link WorkflowContext#commit}, like any action. The
     * receipt is the target. Each application binds {@link Application.ActionBinding#rules} and no other
     * handler.
     *
     * <p>It keeps what it takes, so its rules cannot use a reusable pool, a pool with a window,
     * {@link Pool#add(String, long)}, {@link Pool#estimate} or an {@code otherwise}. If it depends on another
     * hold, take both in one allocation, because the other one could end first.
     *
     * @param name the portable name
     * @param target a public record or a scalar with only what is set aside. If it is the whole row, an edit
     *     to a note makes it a different request
     * @param <T> the target
     * @return a builder
     */
    public static <T> AllocationBuilder<T> allocation(String name, Class<T> target) {
        return new AllocationBuilder<>(name, target);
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

    /** Whether the service does a request once, however often it arrives. */
    boolean isIdempotent() {
        return idempotent;
    }

    /** Whether a saga can reverse it. */
    boolean isCompensable() {
        return compensable;
    }

    /** Whether a workflow can hold it and give it back. The runtime does that itself for an allocation. */
    boolean isUndoable() {
        return undoable;
    }

    /** Whether a hold can change to another target with the same key. */
    boolean isUpdatable() {
        return updatable;
    }

    /** Whether the runtime carries it out itself, so that it only has a policy. */
    boolean isAllocation() {
        return allocation;
    }

    /** The action that uses up what this allocation sets aside, or null. */
    Action<T, ?> appliedBy() {
        return appliedBy;
    }

    RuleSet rules() {
        return rules;
    }

    @Override
    public String toString() {
        return "action " + name;
    }

    /**
     * Collects the options of an allocation.
     *
     * @param <T> the target, which is also the receipt
     */
    public static final class AllocationBuilder<T> {
        private final String name;
        private final Class<T> target;
        private final RuleSet.Builder rules;
        private Key key;
        private Action<T, ?> appliedBy;

        private AllocationBuilder(String name, Class<T> target) {
            this.name = Checks.name("action", name);
            this.target = target;
            this.rules = new RuleSet.Builder("action " + name);
            // An allocation is nothing but its rules, so every application binds them.
            rules.limitedBy();
        }

        /**
         * Says which part of the target names what is set aside. It is required, except with
         * {@link #appliedBy(Action) appliedBy}. To let a workflow try several places in turn, use a key for each, as
         * in {@code Key.fields("load", "dock")}.
         *
         * @param key the key, which every request for the same thing shares
         * @return this builder
         */
        public AllocationBuilder<T> key(Key key) {
            this.key = key;
            return this;
        }

        /**
         * Names the action that uses up what is set aside, for stock that a provider counts. The allocation
         * has the key of that action, and a workflow asks for the allocation first.
         *
         * @param action an action that is not updatable, undoable or compensable. It applies no other
         *     allocation
         * @return this builder
         * @throws IllegalArgumentException if the action is null
         */
        public AllocationBuilder<T> appliedBy(Action<T, ?> action) {
            if (action == null) {
                throw new IllegalArgumentException(
                        "action " + name + ": an action is required. Is a constant used before it is set?");
            }
            appliedBy = action;
            return this;
        }

        /**
         * Lists what the rules can name. Calling this again adds to the list.
         *
         * @param sources each {@link Pool}, {@link Counter} and {@link View} that the rules read or change
         * @return this builder
         * @throws IllegalArgumentException if a source is null or shares its name with a different one
         */
        public AllocationBuilder<T> limitedBy(RuleSource... sources) {
            rules.limitedBy(sources);
            return this;
        }

        /**
         * Waits in line if a pool is short. By default the request is refused. A refused hold is tried again
         * when the numbers change, but keeps no place in line.
         *
         * @return this builder
         */
        public AllocationBuilder<T> waitForRoom() {
            rules.waitForRoom();
            return this;
        }

        /**
         * Says where a request stands in line while its rules make it wait. The default is
         * {@link Place#onArrival}.
         *
         * @param place the place in line
         * @return this builder
         */
        public AllocationBuilder<T> place(Place place) {
            rules.place(place);
            return this;
        }

        /**
         * Checks the options.
         *
         * @return the definition, which later changes to this builder do not affect
         * @throws IllegalArgumentException if the target has no portable form, the key is missing or does not
         *     fit, or there is a key besides that of the action that applies it
         */
        public Action<T, T> build() {
            return new Action<>(this, target);
        }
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
        private boolean idempotent;
        private boolean compensable;
        private boolean undoable;
        private boolean updatable;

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
         * Declares that the service does the work once, however often it gets the same
         * {@link ActionContext#id}, and answers each time with the same receipt. The engine then sends a
         * request again when nobody knows whether it happened, so it needs no lookup. If the service does not
         * keep that promise, the work happens twice.
         *
         * @return this builder
         */
        public Builder<T, R> idempotent() {
            idempotent = true;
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
         * Declares that a hold can change when its target does and its key does not. Each application then
         * binds {@link Application.ActionBinding#update}. Without it a workflow that asks for another target
         * waits, and the old hold stays.
         *
         * @return this builder
         */
        public Builder<T, R> updatable() {
            updatable = true;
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
