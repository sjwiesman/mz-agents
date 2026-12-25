package com.materialize.workflows;

import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;

/**
 * What a definition declares about its rules. The policy itself is bound in each application.
 *
 * @param declared whether each application binds a policy. It can be true without any source, because a
 *     policy can test constants alone
 * @param sources the pools, counters and views that the policy can name
 * @param place where a waiting request stands in line
 * @param waits whether a decision or an allocation waits in line instead of being refused
 */
record RuleSet(boolean declared, List<RuleSource> sources, Place place, boolean waits) {
    RuleSet {
        sources = List.copyOf(sources);
    }

    /** Rejects a rule that names anything but the exact definitions listed here. */
    void check(Definition owner, List<Rule> rules) {
        for (Definition source : RuleCodec.sources(rules)) {
            // Definitions have no equals of their own, so this compares identities.
            if (!sources.contains(source)) {
                throw new IllegalStateException(
                        owner + ": its policy names " + source + ", which limitedBy does not list");
            }
        }
    }

    static final class Builder {
        private final String where;
        /** Pools and counters, which share their names on the wire. */
        private final TreeMap<String, RuleSource> balances = new TreeMap<>(Checks.CODE_POINTS);
        private final TreeMap<String, View<?>> views = new TreeMap<>(Checks.CODE_POINTS);
        private boolean declared;
        private Place place;
        private boolean waits;

        Builder(String where) {
            this.where = where;
        }

        void limitedBy(RuleSource... granted) {
            declared = true;
            for (RuleSource source : granted) {
                switch (source) {
                    case Pool pool -> Checks.add(where, balances, pool);
                    case Counter counter -> Checks.add(where, balances, counter);
                    case View<?> view -> Checks.add(where, views, view);
                    case null -> throw new IllegalArgumentException(
                            where + ": a definition is null. Is a constant used before it is set?");                }
            }
        }

        void place(Place place) {
            if (place == null) {
                throw new IllegalArgumentException(where + ": a place is required");
            }
            this.place = place;
        }

        void waitForRoom() {
            waits = true;
        }

        RuleSet build() {
            if (!declared && waits) {
                throw new IllegalArgumentException(where + ": declare limitedBy to wait for room");
            }
            if (!declared && place != null) {
                throw new IllegalArgumentException(where + ": declare limitedBy to set a place in line");
            }
            var sources = new ArrayList<RuleSource>(balances.values());
            sources.addAll(views.values());
            return new RuleSet(declared, sources, place == null ? Place.onArrival() : place, waits);
        }
    }
}
