package com.materialize.workflows;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.stream.Stream;

/**
 * Something that can run out, such as trucks, seats or tokens. Each key of a pool has a balance of its own.
 *
 * {@snippet :
 * static final Pool TRUCKS = Pool.fixed("trucks", 5);
 * static final Pool SEATS = Pool.live("seats", HALLS, "seats");
 * static final Pool SLOTS = Pool.builder("slots").limit(2).reusable().build();
 * static final Pool TOKENS =
 *         Pool.builder("tokens").limit(100_000).window(Duration.ofMinutes(1)).build();
 * }
 *
 * <p>The limit is the whole supply. The runtime subtracts what requests took, so a view with the limits
 * must not. Use a {@link Counter} for something without a limit.
 */
public final class Pool implements RuleSource {
    private final String name;
    private final View<?> over;
    private final String limitField;
    private final long limit;
    private final String priceField;
    private final long windowMillis;
    private final boolean reusable;
    private final Observable<String, Long> sampler;

    private Pool(Builder builder, Observable<String, Long> sampler) {
        this.name = builder.name;
        this.over = builder.over;
        this.limitField = builder.limitField;
        this.limit = builder.limit;
        this.priceField = builder.priceField;
        this.windowMillis = builder.windowMillis;
        this.reusable = builder.reusable;
        this.sampler = sampler;
    }

    /**
     * Defines a pool with the same limit for every key. What is taken stays taken.
     *
     * @param name the portable name
     * @param limit the units that each key starts with
     * @return the definition
     */
    public static Pool fixed(String name, long limit) {
        return builder(name).limit(limit).build();
    }

    /**
     * Defines a pool whose limits are a column of a view. While a key has no row, requests for it wait and
     * are not refused. If a caller can make up a key, read the row first.
     *
     * @param name the portable name
     * @param over the view with one row for each key
     * @param limitField the portable name of a {@link Live} field with the limit
     * @return the definition
     */
    public static Pool live(String name, View<?> over, String limitField) {
        return builder(name).over(over).limit(limitField).build();
    }

    /**
     * Defines a pool for which a provider says how much is left. It only works with an allocation that a
     * provider {@linkplain Action.AllocationBuilder#appliedBy(Action) applies}.
     *
     * @param name the portable name
     * @param sampler answers how much of a key is left. It has a {@linkplain Observable.Builder#ttl time to
     *     live} and no rules
     * @return the definition
     */
    public static Pool sampled(String name, Observable<String, Long> sampler) {
        var builder = builder(name);
        return new Pool(builder, builder.present("an observable", sampler));
    }

    /**
     * Starts the definition of a pool. Without a limit it starts empty, and rules fill it with
     * {@link #add(String, long)}.
     *
     * @param name the portable name. A counter cannot have the same one
     * @return the builder
     */
    public static Builder builder(String name) {
        return new Builder(Checks.name("pool", name));
    }

    /**
     * A rule that takes units. If they do not fit, a provider call waits. A decision is refused, or waits
     * if its definition says so.
     *
     * @param key the balance to take from
     * @param units how many to take
     * @return the rule, for a {@link Policy} to return
     */
    public Rule.Take take(String key, long units) {
        return take(key, Amount.of(units));
    }

    /**
     * A rule that takes a live number of units, such as {@code ORDERS.live(id, "units")}. The amount cannot
     * depend on a pool or a counter, and a pool with a price takes only plain numbers.
     *
     * @param key the balance to take from
     * @param units how many to take
     * @return the rule, for a {@link Policy} to return
     */
    public Rule.Take take(String key, Amount units) {
        return new Rule.Take(this, key, units, false, List.of());
    }

    /**
     * A rule for a provider call that reports its usage when it ends. It holds these units until then, and
     * the report replaces them. Without a report the whole estimate counts.
     *
     * @param key the balance to take from
     * @param units how many to hold
     * @return the rule, for a {@link Policy} to return
     */
    public Rule.Take estimate(String key, long units) {
        return new Rule.Take(this, key, Amount.of(units), true, List.of());
    }

    /**
     * A rule that puts units into a balance, to return or to fill it. A pool with a window gets its units
     * back on its own and refuses this. An allocation cannot use it either.
     *
     * @param key the balance to add to
     * @param units how many to add
     * @return the rule, for a {@link Policy} to return
     */
    public Rule.Add add(String key, long units) {
        return add(key, Amount.of(units));
    }

    /**
     * A rule that puts a live number of units into a balance, with the limits of
     * {@link #take(String, Amount)} and {@link #add(String, long)}.
     *
     * @param key the balance to add to
     * @param units how many to add
     * @return the rule, for a {@link Policy} to return
     */
    public Rule.Add add(String key, Amount units) {
        return new Rule.Add(this, key, units);
    }

    /**
     * What requests have taken from a key, less what they added. It does not count what this request takes.
     *
     * @param key the balance to look up
     * @return the live amount, for a {@link Condition}
     */
    public Amount used(String key) {
        return Amount.of(Amount.Kind.USED, this, key, "");
    }

    /**
     * What a key still has. A take already tests that its units fit, so use this to keep a reserve. It does
     * not count what this request takes.
     *
     * @param key the balance to look up
     * @return the live amount, for a {@link Condition}
     */
    public Amount left(String key) {
        return Amount.of(Amount.Kind.LEFT, this, key, "");
    }

    @Override
    public String name() {
        return name;
    }

    /** The view with its limits or prices, or null. */
    View<?> over() {
        return over;
    }

    /** The column with the limit, or null for a fixed one. */
    String limitField() {
        return limitField;
    }

    long limit() {
        return limit;
    }

    /** The column with the value of one unit, or null. */
    String priceField() {
        return priceField;
    }

    /** Zero if what was taken does not come back after a while. */
    long windowMillis() {
        return windowMillis;
    }

    boolean isReusable() {
        return reusable;
    }

    /** The observable that says what is left, or null. */
    Observable<String, Long> sampler() {
        return sampler;
    }

    /** What an application with this pool has to declare too. */
    List<Definition> dependencies() {
        return Stream.<Definition>of(over, sampler).filter(Objects::nonNull).toList();
    }

    @Override
    public String toString() {
        return "pool " + name;
    }

    /** Collects the options of a pool. Each method replaces what an earlier call set. */
    public static final class Builder {
        private final String name;
        private View<?> over;
        private String limitField;
        private long limit;
        private String priceField;
        private long windowMillis;
        private boolean reusable;

        private Builder(String name) {
            this.name = name;
        }

        /**
         * Sets the same limit for every key.
         *
         * @param units the whole supply of each key
         * @return this builder
         */
        public Builder limit(long units) {
            limit = Checks.number(where(), "the limit", units);
            limitField = null;
            return this;
        }

        /**
         * Reads the limit of each key from the view of {@link #over}.
         *
         * @param field the portable name of a {@link Live} field
         * @return this builder
         */
        public Builder limit(String field) {
            limitField = Checks.text(where(), "the limit field", field);
            limit = 0;
            return this;
        }

        /**
         * Sets the view that has the limit or the price of each key, or both.
         *
         * @param view the view with one row for each key
         * @return this builder
         */
        public Builder over(View<?> view) {
            over = present("a view", view);
            return this;
        }

        /**
         * Reads the value of one unit from the view of {@link #over}. The limit then counts value, and the
         * runtime values everything that was taken at the current price.
         *
         * @param field the portable name of a {@link Live} field
         * @return this builder
         */
        public Builder price(String field) {
            priceField = Checks.text(where(), "the price field", field);
            return this;
        }

        /**
         * Returns what was taken this long after the decision is made or the call ends. A pool with a window
         * cannot be reusable.
         *
         * @param duration the window, in whole milliseconds
         * @return this builder
         */
        public Builder window(Duration duration) {
            windowMillis = Checks.milliseconds(where(), "the window", duration);
            return this;
        }

        /**
         * Returns what was taken as soon as the call or review ends.
         *
         * @return this builder
         */
        public Builder reusable() {
            reusable = true;
            return this;
        }

        /**
         * Builds the definition.
         *
         * @return the definition
         * @throws IllegalArgumentException if a limit or price field has no view
         */
        public Pool build() {
            // The contract has no place for a field without a view, so the core could not report this.
            if (over == null && (limitField != null || priceField != null)) {
                throw new IllegalArgumentException(where() + ": a limit or price field needs a view");
            }
            return new Pool(this, null);
        }

        private <D extends Definition> D present(String what, D definition) {
            if (definition == null) {
                throw new IllegalArgumentException(
                        where() + ": " + what + " is required. Is a constant used before it is set?");
            }
            return definition;
        }

        private String where() {
            return "pool " + name;
        }
    }
}
