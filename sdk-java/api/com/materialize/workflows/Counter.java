package com.materialize.workflows;

import java.time.Duration;
import java.util.Optional;

/**
 * Something to count, such as failures or bookings. It has no limit of its own. Each key has a count of
 * its own, which starts at zero.
 *
 * {@snippet :
 * static final Counter FAILURES = Counter.of("failures", Duration.ofSeconds(10));
 *
 * static List<Rule> rules(Order order) {
 *     return List.of(
 *             Rule.waitFor(FAILURES.count("carrier").atMost(1)),
 *             FAILURES.add("carrier").when("failed"));
 * }
 * }
 */
public final class Counter implements RuleSource {
    private final String name;
    private final long windowMillis;

    private Counter(String name, long windowMillis) {
        this.name = name;
        this.windowMillis = windowMillis;
    }

    /**
     * Defines a counter that never forgets.
     *
     * @param name the portable name. A pool cannot have the same one
     * @return the definition
     */
    public static Counter of(String name) {
        return new Counter(Checks.name("counter", name), 0);
    }

    /**
     * Defines a counter in which each addition lasts for a while.
     *
     * @param name the portable name. A pool cannot have the same one
     * @param window how long an addition counts, in whole milliseconds
     * @return the definition
     */
    public static Counter of(String name, Duration window) {
        Checks.name("counter", name);
        return new Counter(name, Checks.milliseconds("counter " + name, "the window", window));
    }

    /**
     * The count of a key before this request adds anything.
     *
     * @param key the key to look up, which need not exist yet
     * @return the live count, for a {@link Condition}
     */
    public Amount count(String key) {
        return Amount.of(Amount.Kind.COUNT, this, key, "");
    }

    /**
     * A rule that counts one more once the request goes ahead.
     *
     * @param key the key to count
     * @return the rule. {@link Rule.Count#when(String)} makes it depend on the outcome
     */
    public Rule.Count add(String key) {
        return add(key, 1);
    }

    /**
     * A rule that adds to the count once the request goes ahead.
     *
     * @param key the key to count
     * @param n how much to add. A negative number corrects an earlier count
     * @return the rule. {@link Rule.Count#when(String)} makes it depend on the outcome
     */
    public Rule.Count add(String key, long n) {
        return new Rule.Count(this, key, n, Optional.empty());
    }

    @Override
    public String name() {
        return name;
    }

    /** Zero counts forever. */
    long windowMillis() {
        return windowMillis;
    }

    @Override
    public String toString() {
        return "counter " + name;
    }
}
