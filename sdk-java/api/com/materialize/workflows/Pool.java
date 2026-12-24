package com.materialize.workflows;

/**
 * Something that can run out, such as trucks or seats. Each key of a pool has a balance of its own.
 *
 * {@snippet :
 * static final Pool TRUCKS = Pool.fixed("trucks", 5);
 * }
 */
public final class Pool implements Definition {
    private final String name;
    private final long limit;

    private Pool(String name, long limit) {
        this.name = Checks.name("pool", name);
        this.limit = Checks.number(toString(), "the limit", limit);
    }

    /**
     * Defines a pool with the same limit for every key. What is taken stays taken.
     *
     * @param name the portable name
     * @param limit the units that each key starts with
     * @return the definition
     */
    public static Pool fixed(String name, long limit) {
        return new Pool(name, limit);
    }

    /**
     * A rule that takes units. The request waits until they fit.
     *
     * @param key the balance to take from
     * @param units how many to take
     * @return the rule, for a {@link Policy} to return
     */
    public Rule take(String key, long units) {
        return new Rule.Take(this, key, units);
    }

    @Override
    public String name() {
        return name;
    }

    long limit() {
        return limit;
    }

    @Override
    public String toString() {
        return "pool " + name;
    }
}
