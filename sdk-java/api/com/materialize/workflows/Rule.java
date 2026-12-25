package com.materialize.workflows;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Stream;

/**
 * A condition or change that the runtime applies when it admits a request. All conditions and takes of a
 * request pass together, and then all its changes happen together.
 *
 * {@snippet :
 * static List<Rule> rules(Order order) {
 *     return List.of(
 *             Rule.require(STRIKES.count(order.buyer()).atMost(2)).otherwise(BLOCKED.add(order.buyer())),
 *             STOCK.take(order.sku(), order.units()));
 * }
 * }
 */
public sealed interface Rule {
    /**
     * Refuses the request if the condition does not hold. A decision publishes its other result. A commit
     * is refused for good. A hold is refused, and tried again when the numbers change. An observable or a
     * model cannot use it.
     *
     * @param condition the condition to test
     * @return the rule
     */
    static Check require(Condition condition) {
        return new Check(condition, false, List.of());
    }

    /**
     * Keeps the request waiting until the condition holds. It works everywhere and never refuses.
     *
     * @param condition the condition to wait for
     * @return the rule
     */
    static Check waitFor(Condition condition) {
        return new Check(condition, true, List.of());
    }

    /** A rule that adds to a pool or a counter. Only these can follow a failure. */
    sealed interface Change extends Rule {}

    /**
     * Tests live amounts, from {@link Rule#require} or {@link Rule#waitFor}.
     *
     * @param condition the condition to test
     * @param waits whether the request waits, and is not refused, while the condition does not hold
     * @param otherwise the only changes that happen if this rule refuses the request
     */
    record Check(Condition condition, boolean waits, List<Change> otherwise) implements Rule {
        /** Copies the changes. */
        public Check {
            Objects.requireNonNull(condition, "a rule needs a condition");
            otherwise = List.copyOf(otherwise);
        }

        /**
         * Also makes these changes if this rule is the one that refuses. The other changes of the request do
         * not happen then. Only a decision can use it, and only with {@link Rule#require}.
         *
         * @param changes what to add to a pool or a counter
         * @return the rule with these changes after those it has
         */
        public Check otherwise(Change... changes) {
            return new Check(condition, waits, append(otherwise, changes));
        }
    }

    /**
     * Takes units from a pool, from {@link Pool#take(String, long)} or {@link Pool#estimate}.
     *
     * @param pool the pool
     * @param key the balance in the pool
     * @param units how many units
     * @param estimate whether the usage that the provider reports replaces the units
     * @param otherwise the only changes that happen if the request is refused because the units do not fit
     */
    record Take(Pool pool, String key, Amount units, boolean estimate, List<Change> otherwise) implements Rule {
        /** Checks the key and the units, and copies the changes. */
        public Take {
            Checks.text(pool.toString(), "a key", key);
            units.checkUnits(pool);
            otherwise = List.copyOf(otherwise);
        }

        /**
         * Takes a fixed number of units.
         *
         * @param pool the pool
         * @param key the balance in the pool
         * @param units how many units
         */
        public Take(Pool pool, String key, long units) {
            this(pool, key, Amount.of(units), false, List.of());
        }

        /**
         * Also makes these changes if this take is the one that does not fit. The other changes of the
         * request do not happen then. Only a decision that does not wait can use it.
         *
         * @param changes what to add to a pool or a counter
         * @return the rule with these changes after those it has
         */
        public Take otherwise(Change... changes) {
            return new Take(pool, key, units, estimate, append(otherwise, changes));
        }
    }

    /**
     * Puts units into a pool, from {@link Pool#add(String, long)}.
     *
     * @param pool the pool
     * @param key the balance in the pool
     * @param units how many units
     */
    record Add(Pool pool, String key, Amount units) implements Change {
        /** Checks the key and the units. */
        public Add {
            Checks.text(pool.toString(), "a key", key);
            units.checkUnits(pool);
        }
    }

    /**
     * Adds to a counter, from {@link Counter#add(String)}.
     *
     * @param counter the counter
     * @param key the key to count
     * @param n how much to add
     * @param when the outcome that makes it count, or empty to count once the request goes ahead
     */
    record Count(Counter counter, String key, long n, Optional<String> when) implements Change {
        /** Checks the key and the outcome. */
        public Count {
            Checks.text(counter.toString(), "a key", key);
            when.ifPresent(outcome -> Checks.text(counter.toString(), "an outcome", outcome));
        }

        /**
         * Counts only if the request ends in this way. A provider call ends as {@code done} or
         * {@code failed}. A decision with a review ends as one of the labels of the review. A change in
         * {@code otherwise} cannot use it.
         *
         * @param outcome the outcome that makes it count
         * @return the rule
         */
        public Count when(String outcome) {
            return new Count(counter, key, n, Optional.of(outcome));
        }
    }

    private static List<Change> append(List<Change> changes, Change... more) {
        return Stream.concat(changes.stream(), Stream.of(more)).toList();
    }
}
