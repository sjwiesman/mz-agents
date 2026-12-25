package com.materialize.workflows;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * A whole number that can depend on live values, such as what is left in a pool. The runtime fills those
 * in when it decides, so a policy can calculate with an amount but never sees its value.
 *
 * {@snippet :
 * Rule.require(STOCK.left(sku).minus(order.units()).atLeast(10))
 * }
 *
 * <p>Live values come from {@link View#live}, {@link Pool#used}, {@link Pool#left} and
 * {@link Counter#count}. An amount is a constant plus whole multiples of them. Compute anything else, such
 * as the product of two columns, in the view.
 *
 * <p>Two amounts are equal if they are written alike. That says nothing about their live values, which
 * only a {@link Condition} compares. Arithmetic that does not fit in a {@code long} throws
 * {@link ArithmeticException}.
 */
public final class Amount {
    enum Kind {
        LIVE,
        USED,
        LEFT,
        COUNT
    }

    /** A multiple of one value. The field is empty unless the value is a live column. */
    record Term(long times, Kind kind, Definition source, String key, String field) {
        Term {
            Checks.text(source.toString(), "a key", key);
        }
    }

    private final long constant;
    /** As written. The core adds up the multiples of the same value. */
    private final List<Term> terms;

    private Amount(long constant, List<Term> terms) {
        this.constant = constant;
        this.terms = List.copyOf(terms);
    }

    /**
     * An amount without live values.
     *
     * @param constant the number
     * @return the amount
     */
    public static Amount of(long constant) {
        return new Amount(constant, List.of());
    }

    static Amount of(Kind kind, Definition source, String key, String field) {
        return new Amount(0, List.of(new Term(1, kind, source, key, field)));
    }

    /**
     * Adds another amount.
     *
     * @param other the amount to add
     * @return the sum
     */
    public Amount plus(Amount other) {
        var sum = new ArrayList<>(terms);
        sum.addAll(other.terms);
        return new Amount(Math.addExact(constant, other.constant), sum);
    }

    /**
     * Adds a number.
     *
     * @param other the number to add
     * @return the sum
     */
    public Amount plus(long other) {
        return plus(of(other));
    }

    /**
     * Subtracts another amount.
     *
     * @param other the amount to subtract
     * @return the difference
     */
    public Amount minus(Amount other) {
        return plus(other.times(-1));
    }

    /**
     * Subtracts a number.
     *
     * @param other the number to subtract
     * @return the difference
     */
    public Amount minus(long other) {
        return minus(of(other));
    }

    /**
     * Multiplies by a number.
     *
     * @param factor the number to multiply by
     * @return the product
     */
    public Amount times(long factor) {
        var product = new ArrayList<Term>();
        for (Term term : terms) {
            long times = Math.multiplyExact(term.times(), factor);
            product.add(new Term(times, term.kind(), term.source(), term.key(), term.field()));
        }
        return new Amount(Math.multiplyExact(constant, factor), product);
    }

    /**
     * Tests that this is at most another amount.
     *
     * @param other the upper bound
     * @return the condition, for {@link Rule#require} or {@link Rule#waitFor}
     */
    public Condition atMost(Amount other) {
        return new Condition(minus(other));
    }

    /**
     * Tests that this is at most a number.
     *
     * @param other the upper bound
     * @return the condition, for {@link Rule#require} or {@link Rule#waitFor}
     */
    public Condition atMost(long other) {
        return atMost(of(other));
    }

    /**
     * Tests that this is at least another amount.
     *
     * @param other the lower bound
     * @return the condition, for {@link Rule#require} or {@link Rule#waitFor}
     */
    public Condition atLeast(Amount other) {
        return other.atMost(this);
    }

    /**
     * Tests that this is at least a number.
     *
     * @param other the lower bound
     * @return the condition, for {@link Rule#require} or {@link Rule#waitFor}
     */
    public Condition atLeast(long other) {
        return atLeast(of(other));
    }

    /**
     * Tests that this is less than another amount.
     *
     * @param other the amount that this stays below
     * @return the condition, for {@link Rule#require} or {@link Rule#waitFor}
     */
    public Condition lessThan(Amount other) {
        // Amounts are whole, so a smaller one differs by at least one.
        return new Condition(minus(other).plus(1));
    }

    /**
     * Tests that this is less than a number.
     *
     * @param other the number that this stays below
     * @return the condition, for {@link Rule#require} or {@link Rule#waitFor}
     */
    public Condition lessThan(long other) {
        return lessThan(of(other));
    }

    /**
     * Tests that this is more than another amount.
     *
     * @param other the amount that this stays above
     * @return the condition, for {@link Rule#require} or {@link Rule#waitFor}
     */
    public Condition moreThan(Amount other) {
        return other.lessThan(this);
    }

    /**
     * Tests that this is more than a number.
     *
     * @param other the number that this stays above
     * @return the condition, for {@link Rule#require} or {@link Rule#waitFor}
     */
    public Condition moreThan(long other) {
        return moreThan(of(other));
    }

    long constant() {
        return constant;
    }

    List<Term> terms() {
        return terms;
    }

    /** Rejects a negative number of units. Only the runtime can tell whether a live amount is negative. */
    void checkUnits(Pool pool) {
        if (terms.isEmpty()) {
            Checks.number(pool.toString(), "the units", constant);
        }
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof Amount amount && constant == amount.constant && terms.equals(amount.terms);
    }

    @Override
    public int hashCode() {
        return 31 * Long.hashCode(constant) + terms.hashCode();
    }

    @Override
    public String toString() {
        var out = new StringBuilder().append(constant);
        for (Term term : terms) {
            String value = term.kind() == Kind.LIVE ? term.field() : term.kind().name().toLowerCase(Locale.ROOT);
            out.append(" + ").append(term.times()).append(" * ").append(value);
            out.append(" of ").append(term.source()).append('/').append(term.key());
        }
        return out.toString();
    }
}
