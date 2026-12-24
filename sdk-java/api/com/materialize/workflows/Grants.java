package com.materialize.workflows;

import java.util.List;
import java.util.TreeMap;

/** Everything that a function can reach, sorted by name. */
record Grants(List<View<?>> views, List<Compute<?, ?>> computes, List<Action<?, ?>> actions) {

    static final class Builder {
        private final String where;
        private final TreeMap<String, View<?>> views = new TreeMap<>(Checks.CODE_POINTS);
        private final TreeMap<String, Compute<?, ?>> computes = new TreeMap<>(Checks.CODE_POINTS);
        private final TreeMap<String, Action<?, ?>> actions = new TreeMap<>(Checks.CODE_POINTS);

        Builder(String where) {
            this.where = where;
        }

        void reads(View<?>... granted) {
            for (View<?> view : granted) {
                Checks.add(where, views, view);
            }
        }

        void calls(Compute<?, ?>... granted) {
            for (Compute<?, ?> compute : granted) {
                Checks.add(where, computes, compute);
            }
        }

        void commits(Action<?, ?>... granted) {
            for (Action<?, ?> action : granted) {
                Checks.add(where, actions, action);
            }
        }

        /** Each header names every change that its calls can make, so a reader sees them in one place. */
        Grants build() {
            for (Compute<?, ?> compute : computes.values()) {
                for (Action<?, ?> action : compute.grants().actions()) {
                    if (actions.get(action.name()) != action) {
                        throw new IllegalArgumentException(
                                where + ": it calls " + compute + ", so it must list " + action + " in commits too");
                    }
                }
            }
            return new Grants(
                    List.copyOf(views.values()), List.copyOf(computes.values()), List.copyOf(actions.values()));
        }
    }
}
